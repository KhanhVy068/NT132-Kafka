"""Multi-item demo job, launched in the test Compose network by the dashboard."""
from contextlib import ExitStack, closing
from datetime import datetime, timezone
import json
import os
import time
from uuid import uuid4

from confluent_kafka import TopicPartition as TP
from psycopg.types.json import Jsonb

from common.kafka_client import create_consumer, create_producer, deserialize_event
from config.topics import TOPIC_INVENTORY_UPDATED as TOPIC
from services.inventory import database as inventory, product_service
from services.notification import database as notifications
from services.order.producer import create_order, publish_order
from services.payment import database as payments
from services.payment.consumer import simulate_payment
from services.payment.settings import PaymentSettings
from services.stock_view import database as view


class Conflict(Exception):
    pass


def require(ok, detail):
    if not ok:
        raise Conflict(detail)


def now():
    return datetime.now(timezone.utc).isoformat()


def migrate(db, uc):
    schema = {4: "uc04", 5: "uc05"}[uc]
    with db.transaction():
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        db.execute(f"SET search_path TO {schema}")
        db.execute("""CREATE TABLE IF NOT EXISTS baskets(
            id text PRIMARY KEY, data jsonb NOT NULL)""")
        db.execute("""CREATE TABLE IF NOT EXISTS basket_history(
            seq bigserial PRIMARY KEY, id text NOT NULL REFERENCES baskets(id),
            at timestamptz DEFAULT clock_timestamp(), action text, data jsonb NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS basket_timeline ON basket_history(id,seq)")


def save(db, state, action):
    state["timestamp"] = now()
    key = state["session_id"] if "group_id" in state else state["parent_order_id"]
    with db.transaction():
        db.execute("""INSERT INTO baskets(id,data) VALUES (%s,%s)
                      ON CONFLICT(id) DO UPDATE SET data=excluded.data""", (key, Jsonb(state)))
        db.execute("INSERT INTO basket_history(id,action,data) VALUES (%s,%s,%s)",
                   (key, action, Jsonb(state)))


def stock(inv, pid):
    p = product_service.get_product(inv, pid)
    require(p and p["is_active"], f"Sản phẩm không tồn tại hoặc đã ngừng hoạt động: {pid}")
    return dict(stock=p["stock"], version=p["version"])


def submit(db, inv, state, items, payment_result="success"):
    settings = PaymentSettings.from_env()
    parent = state["parent_order_id"]
    lines = []
    with inv.transaction():
        inv.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        for i, item in enumerate(items):
            snap = stock(inv, item["product_id"])
            candidates = (f"{parent}-{i}-{k}" for k in range(10000))
            oid = next((s for s in candidates if simulate_payment(s, settings)
                        == (payment_result == "success")), None)
            require(oid, "Payment hiện tại không hỗ trợ kết quả yêu cầu")
            lines.append(dict(**item, child_order_id=oid, snapshot=snap, stock_view=snap,
                              payment="WAIT", inventory="WAIT", notification="WAIT", status="WAIT"))
    state.update(items=lines, phase="SENDING", payment_result=payment_result, status="WAIT")
    save(db, state, "snapshot")
    producer = create_producer()
    for line in lines:
        event = create_order(line["product_id"], line["quantity"], order_id=line["child_order_id"])
        try:
            line["delivery"] = publish_order(producer, event)
        except RuntimeError:
            line["status"] = "UNCONFIRMED"
        line["timestamp"] = now()
    save(db, state, "published")


def summarize(lines):
    values = {r["status"] for r in lines}
    return "WAIT" if "WAIT" in values else next(iter(values)) if len(values) == 1 else "PARTIAL"


def refresh(inv, pay, note, state):
    for line in state["items"]:
        oid = line["child_order_id"]
        row = inventory.get_reservation(inv, oid)
        if not row:
            continue
        require((row["product_id"], row["quantity"]) == (line["product_id"], line["quantity"]),
                "Sai đơn con")
        if row["status"] == "REJECTED":
            line.update(status="REJECTED", payment="REJECTED", inventory="REJECTED",
                        notification="N/A")
            continue
        line["reservation"] = row["status"]
        decision = pay.execute("SELECT payment_event FROM payment_decisions WHERE order_id=%s",
                               (oid,)).fetchone()
        if not decision:
            continue
        event = decision["payment_event"]
        eid = event["event_id"]
        success = event["data"]["success"]
        line.update(event_id=eid, payment="SUCCESS" if success else "FAILURE")
        applied = inv.execute("SELECT 1 FROM processed_events WHERE event_id=%s", (eid,)).fetchone()
        if applied and (success or row["status"] == "RELEASED"):
            line["inventory"] = "SUCCESS" if success else "RELEASED"
        receipt = note.execute("SELECT payload FROM notifications WHERE order_id=%s", (oid,)).fetchone()
        if receipt:
            line["notification"] = "SUCCESS" if receipt["payload"] == event else "ERROR"
        if "WAIT" not in (line["inventory"], line["notification"]):
            line["status"] = (line["payment"] if line["notification"] == "SUCCESS"
                              and line["payment"] == state["payment_result"].upper() else "ERROR")
    state["order_status"] = summarize(state["items"])
    state["status"] = state["order_status"]


def compare(inv, state):
    for line in state["items"]:
        before = line["snapshot"]
        rejected = line["status"] == "REJECTED"
        expected = dict(stock=before["stock"] - (0 if rejected else line["quantity"]),
                        version=before["version"] + int(not rejected))
        actual = stock(inv, line["product_id"])
        line.update(source=actual, external_change=actual != expected,
                    synced=actual == expected == line["stock_view"])
    state["external_change"] = any(r["external_change"] for r in state["items"])
    state["synced"] = bool(state["items"]) and all(r["synced"] for r in state["items"])
    state["status"] = "CONFLICT" if state["external_change"] else state["phase"]
    if state["phase"] in ("NORMAL_DONE", "REPLAYED") and state["synced"]:
        state["status"] = "PARTIAL" if any(r["status"] == "REJECTED" for r in state["items"]) else "SUCCESS"


def positions(client, offsets, reset=False):
    parts = [TP(TOPIC, int(p), offset) for p, offset in offsets.items()]
    if reset:
        for tp in parts:
            low, high = client.get_watermark_offsets(tp, timeout=5)
            require(low <= tp.offset < high, "Offset đã hết hạn")
    result = client.commit(offsets=parts, asynchronous=False)
    require(all(not tp.error for tp in result), "Không commit được offset")
    committed = client.committed(parts, timeout=5)
    require({str(tp.partition): tp.offset for tp in committed} == offsets, "Offset không khớp")
    return committed


def consume(client, state, mode):
    require(mode in ("normal", "fault", "replay"), "Sai chế độ xử lý")
    pending = {r["product_id"]: r for r in state["items"] if r["status"] != "REJECTED"}
    deadline = time.monotonic() + 55
    while pending:
        require(time.monotonic() < deadline, "Chưa nhận đủ StockUpdated")
        msg = client.poll(.5)
        if msg is None:
            continue
        require(not msg.error(), "Lỗi đọc Kafka")
        if not msg.value():
            continue
        event = deserialize_event(msg)
        data = event["data"]
        line = pending.get(data["product_id"])
        if not line or data["version"] <= line["snapshot"]["version"]:
            continue
        view.validate_event(event)
        p, n = str(msg.partition()), msg.offset()
        require((data["version"], data["stock_after"]) ==
                (line["source"]["version"], line["source"]["stock"]), "Sai phiên bản Kafka")
        record = dict(partition=msg.partition(), offset=n, event_id=event["event_id"])
        if mode != "replay":
            line["kafka"] = record
            state["offsets"].setdefault(p, n)
        else:
            require(record == line["kafka"], "Sai sự kiện replay")
        require(event["event_id"] not in state["processed_events"], "Trùng sự kiện")
        state["processed_events"].append(event["event_id"])
        # Demo bug: add the reserved quantity to the old balance instead of deducting it.
        balance = (line["snapshot"]["stock"] + line["quantity"]
                   if mode == "fault" else data["stock_after"])
        line["stock_view"] = dict(stock=balance, version=data["version"])
        state["ends"][p] = n + 1
        del pending[data["product_id"]]


def replay_job(db, inv, pay, note, state, action, items):
    phases = {"normal": "NORMAL", "order": "ARMED", "fault-off": "FAULTY", "prepare": "OFF",
              "reset-offset": "PREPARED", "replay": "RESET"}
    require(state["phase"] == phases[action], "Thao tác không phù hợp trạng thái phiên")
    with closing(create_consumer(state["group_id"], config_overrides={
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "auto.offset.reset": "error", "isolation.level": "read_committed"})) as client:
        if action in ("normal", "order"):
            parts = client.list_topics(timeout=5).topics[TOPIC].partitions
            client.assign([TP(TOPIC, p, client.get_watermark_offsets(TP(TOPIC, p), timeout=5)[1])
                           for p in parts])
            submit(db, inv, state, items)
            deadline = time.monotonic() + 55
            while True:
                refresh(inv, pay, note, state)
                if all(r["status"] == "REJECTED" or r["payment"] == "SUCCESS"
                       for r in state["items"]):
                    break
                require(time.monotonic() < deadline, "Chưa hoàn tất giữ kho và Payment")
                time.sleep(.25)
            compare(inv, state)
            require(not state["external_change"], "Kho thay đổi ngoài phiên")
            consume(client, state, "normal" if action == "normal" else "fault")
            if state["ends"]:
                positions(client, state["ends"])
                state["phase"] = "NORMAL_DONE" if action == "normal" else "FAULTY"
            else:
                state["phase"] = "REJECTED"
        else:
            compare(inv, state)
            require(not state["external_change"], "Kho thay đổi ngoài phiên")
            if action == "fault-off":
                state["phase"] = "OFF"
            elif action == "prepare":
                for line in state["items"]:
                    line["stock_view"] = line["snapshot"]
                    if "kafka" in line:
                        state["processed_events"].remove(line["kafka"]["event_id"])
                state["phase"] = "PREPARED"
            elif action == "reset-offset":
                positions(client, state["offsets"], reset=True)
                state["phase"] = "RESET"
            else:
                parts = client.committed([TP(TOPIC, int(p)) for p in state["offsets"]], timeout=5)
                require({str(t.partition): t.offset for t in parts} == state["offsets"], "Sai offset")
                client.assign(parts)
                consume(client, state, "replay")
                compare(inv, state)
                require(state["synced"], "Replay chưa đồng bộ")
                positions(client, state["ends"])
                state["phase"] = "REPLAYED"
        compare(inv, state)


def run(uc, action, project, key=None, items=None, payment_result=None):
    require(project and os.getenv("UC02_PROJECT") == project, "Sai project")
    with ExitStack() as stack:
        db, inv, pay, note = [stack.enter_context(m.get_connection())
                              for m in (view, inventory, payments, notifications)]
        # Serialize transitions within a session, including retries from another host worker.
        key = key or uuid4().hex
        require(db.execute("SELECT pg_try_advisory_lock(%s,hashtext(%s)) ok", (uc, key))
                .fetchone()["ok"], "Phiên đang bận")
        migrate(db, uc)
        if action in ("create", "normal") or (uc == 5 and action == "order"):
            state = dict(session_id=key if uc == 4 else uuid4().hex,
                         parent_order_id=uuid4().hex if uc == 4 else key,
                         items=[], phase="ARMED" if uc == 4 else "NEW")
            if uc == 4:
                state.update(group_id="uc04-basket-"+key, offsets={}, ends={}, processed_events=[])
                if action == "normal":
                    state["phase"] = "NORMAL"
        else:
            row = db.execute("SELECT data FROM baskets WHERE id=%s", (key,)).fetchone()
            if not row:
                return dict(error="Không tìm thấy phiên hoặc đơn", code=404)
            state = row["data"]
        if action == "history":
            return [dict(at=r["at"].isoformat(), action=r["action"], result=r["data"])
                    for r in db.execute("SELECT * FROM basket_history WHERE id=%s ORDER BY seq", (key,))]
        previous = json.dumps(state, sort_keys=True)
        if uc == 5:
            if action == "order":
                submit(db, inv, state, items, payment_result)
            refresh(inv, pay, note, state)
            state["phase"] = state["status"]
        elif action == "status" and state["items"]:
            refresh(inv, pay, note, state)
            compare(inv, state)
        elif action not in ("create", "status"):
            try:
                replay_job(db, inv, pay, note, state, action, items)
            except Conflict as exc:
                if state["phase"] == "NORMAL":
                    raise  # validation failed before the snapshot was persisted
                db.execute("INSERT INTO basket_history(id,action,data) VALUES (%s,%s,%s)",
                           (key, action, Jsonb(dict(error=str(exc), items=state["items"]))))
                raise
        if action != "status" or previous != json.dumps(state, sort_keys=True):
            save(db, state, action)
        return state


if __name__ == "__main__":
    try:
        print(json.dumps(run(**payload)))
    except Conflict as exc:
        print(json.dumps(dict(error=str(exc), code=409)))
