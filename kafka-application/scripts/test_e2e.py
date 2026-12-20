"""Run from kafka-application: python scripts/test_e2e.py [--run-id ID] [--timeout 120].

Uses the selected Compose services. Leaves E2E records in place.
The observer assigns partitions directly and never commits offsets.
"""
import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4


def launch():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default=uuid4().hex[:16])
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if not re.fullmatch("[A-Za-z0-9-]{1,32}", args.run_id) or args.timeout < 1:
        parser.error("Use 1-32 letters, digits or hyphens and a positive timeout")
    root = Path(__file__).resolve().parents[1]
    if __package__:
        from .deployment import selection
    else:
        from deployment import selection
    project, filename, _, compose = selection(dashboard=False)
    if not (root / filename).is_file():
        raise RuntimeError("Missing " + filename)
    config = json.loads(subprocess.check_output(
        compose + ["config", "--format", "json"], cwd=root, timeout=20))
    if config["name"] != project:
        raise RuntimeError("Unexpected project")
    env = {"EXPECTED_BOOTSTRAP": config["services"]["payment"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"]}
    for service in ("inventory", "notification", "stock-view"):
        prefix = service.upper().replace("-", "_") + "_DB_"
        settings = config["services"][service]["environment"]
        for key in ("HOST", "PORT", "NAME", "USER", "PASSWORD"):
            env[prefix + key] = settings[prefix + key]
    # Only this child process receives the app settings, via stdin, never argv.
    code = Path(__file__).read_text(encoding="utf-8")
    bootstrap = ("import sys,json,os; env,src,r,t=json.load(sys.stdin); "
                 "os.environ.update(env); scope={'__name__':'e2e'}; "
                 "exec(compile(src,'test_e2e.py','exec'),scope); scope['run'](r,t)")
    return subprocess.run(compose + ["exec", "-T", "payment", "python", "-Bu", "-c", bootstrap],
                          cwd=root, input=json.dumps([env, code, args.run_id, args.timeout]),
                          text=True, timeout=args.timeout + 45).returncode


def run(run_id, timeout):
    from common.kafka_client import create_consumer, create_producer
    from config.kafka_config import BOOTSTRAP_SERVERS
    from config.topics import (TOPIC_ORDERS as orders, TOPIC_INVENTORY_RESULTS as results,
                               TOPIC_INVENTORY_UPDATED as updates, TOPIC_PAYMENTS_RESULTS as payments)
    from confluent_kafka import KafkaError, TopicPartition, ConsumerGroupTopicPartitions
    from confluent_kafka.admin import AdminClient
    from services.inventory import database as inventory
    from services.inventory.cdc_adapter import PRODUCTS_TOPIC, RESERVATIONS_TOPIC
    from services.notification import database as notification
    from services.payment import database as payment
    from services.payment.consumer import simulate_payment
    from services.payment.settings import PaymentSettings
    from services.stock_view import database as stock_view
    from services.order.producer import create_order, publish_order

    prefix = "E2E-" + run_id + "-"
    print("Run", run_id, "timeout", timeout)
    deadline = time.monotonic() + timeout
    settings = PaymentSettings.from_env()
    if BOOTSTRAP_SERVERS != os.environ["EXPECTED_BOOTSTRAP"] or settings.mode != "random" or not 0 < settings.success_rate < 1:
        raise RuntimeError("Expected configured broker and deterministic random Payment mode")
    os.environ.update(PGCONNECT_TIMEOUT="5", PGOPTIONS="-c statement_timeout=5000")

    def remaining():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("E2E deadline reached")
        return min(10, left)

    # Each ordered list is the exact expected CDC stock history from version 0.
    histories = [[100, 95], [100, 95, 100], [10], [100, 95], list(range(10, -1, -1))]
    products = [prefix + f"TC{i:02}" for i in range(1, 6)]
    expected = dict(zip(products, histories))
    requests = {}
    for i, product in enumerate(products):
        for j in range(20 if i == 4 else 1):
            # Pick IDs using the running service's own deterministic simulator.
            oid = next(candidate for k in range(10000)
                       if simulate_payment(candidate := f"{product}-{j:02}-{k}", settings) == (i != 1))
            requests[oid] = (product, [5, 5, 20, 5, 1][i])

    with ExitStack() as stack:
        inv, pay, note, view = [stack.enter_context(module.get_connection())
                                for module in (inventory, payment, notification, stock_view)]
        tables = [(inv, "products"), (inv, "reservations"), (inv, "processed_events"),
                  (inv, "consumer_errors"), (inv, "outbox_events"), (pay, "payment_decisions"),
                  (note, "notifications"), (view, "stock_levels"), (view, "processed_events")]

        def snapshot():
            return [db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall() for db, table in tables]

        before = snapshot()
        if any(row.get(key, "").startswith(prefix) for rows in before for row in rows
               for key in ("product_id", "order_id")):
            raise RuntimeError("Run ID already used, choose another")
        observer = create_consumer(prefix + "observer", config_overrides={
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "enable.partition.eof": True, "isolation.level": "read_committed",
            "allow.auto.create.topics": False})
        stack.callback(observer.close)
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        topics = [orders, results, updates, payments, PRODUCTS_TOPIC, RESERVATIONS_TOPIC]
        metadata = observer.list_topics(timeout=remaining()).topics
        partitions = [TopicPartition(t, p) for t in topics for p in metadata[t].partitions]
        if len(metadata[orders].partitions) != 2:
            raise RuntimeError("Expected P0 and P1")

        def ends():
            return {(tp.topic, tp.partition): observer.get_watermark_offsets(
                tp, timeout=remaining())[1] for tp in partitions}

        start = ends()
        observer.assign([TopicPartition(t, p, offset) for (t, p), offset in start.items()])
        groups = {"inventory-group": [orders, payments], "notification-group": [payments],
                  "stock-view-group": [updates], "payment-group": [results],
                  "nt132-cdc-adapter-group": [PRODUCTS_TOPIC, RESERVATIONS_TOPIC]}

        def caught_up(target):
            for group, subscriptions in groups.items():
                request = ConsumerGroupTopicPartitions(group)
                offsets = admin.list_consumer_group_offsets([request], request_timeout=remaining())
                committed = {(p.topic, p.partition): p.offset for p in
                             offsets[group].result(timeout=remaining()).topic_partitions}
                if any(committed.get(key, -1) < end for key, end in target.items()
                       if key[0] in subscriptions and end > start[key]):
                    return False
            return True

        # Never write to an existing product, even if another run races this one.
        producer = create_producer()
        with inv.transaction():
            for product, history in expected.items():
                if not inventory.seed_product(inv, product, history[0]):
                    raise RuntimeError("Product collision")
        sent = []
        distribution = Counter()
        for oid, (product, qty) in requests.items():
            event = create_order(product, qty, oid)
            batch = [event]
            if product == products[3]:
                batch.extend([event, create_order(product, qty, oid)])
            for item in batch:
                receipt = publish_order(producer, item, timeout=remaining())
                sent.append(item)
                if product == products[4]:
                    distribution[receipt["partition"]] += 1
        print("Orders delivered", len(sent), "TC05 partitions", dict(distribution))

        events = defaultdict(list)
        target = start.copy()
        observed_end = start.copy()
        minimum = dict(zip(topics, [26, 24, 19, 13, 19, 25]))
        settled = False
        while time.monotonic() < deadline:
            for message in observer.consume(100, timeout=min(0.4, remaining())):
                key = (message.topic(), message.partition())
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        observed_end[key] = message.offset()
                        continue
                    raise RuntimeError(str(message.error().code()))
                observed_end[key] = message.offset() + 1
                topic = message.topic()
                value = json.loads(message.value())
                value = value.get("payload", value)
                data = value.get("after") or value.get("data") or {}
                if not any(data.get(k, "").startswith(prefix) for k in ("product_id", "order_id")):
                    continue
                events[topic].append(value)
                target[topic, message.partition()] = message.offset() + 1
            if all(len(events[t]) >= n for t, n in minimum.items()) and caught_up(target):
                end = ends()
                if all(observed_end[key] >= offset for key, offset in end.items()):
                    settled = True
                    break
        print("Observed", {t: len(events[t]) for t in topics}, "settled", settled)
        after = snapshot()
        print("Table sizes", [(t, len(a), len(b)) for (_, t), a, b in zip(tables, before, after)])
        # Avoid a quadratic scan of every historical event after large Flash Sales.
        # Compare entire rows, including JSON values, by the schema's primary key.
        def preserved(table, old, new):
            if not old:
                return True
            keys = ("topic", "partition_id", "kafka_offset") if table == "consumer_errors" else (next(iter(old[0])),)
            def pk(row):
                return tuple(row[k] for k in keys)
            current = {pk(row): row for row in new}
            return all(current.get(pk(row)) == row for row in old)

        unchanged = all(preserved(table, old, new)
                        for (_, table), old, new in zip(tables, before, after))
        print("Existing rows unchanged", unchanged)

        def index(rows, key):
            return {r[key]: r for r in rows if r[key].startswith(prefix)}

        stock = index(after[0], "product_id")
        reservations = index(after[1], "order_id")
        decisions = index(after[5], "order_id")
        notices = index(after[6], "order_id")
        projection = index(after[7], "product_id")
        processed = {r["event_id"] for r in after[2]}
        projected = {r["event_id"] for r in after[8]}
        checks = []

        def report(num, ok, *detail):
            checks.append(bool(ok))
            print(f"TC{num:02}", "PASS" if ok else "FAIL", *detail)

        def same_stock(pid):
            pair = (expected[pid][-1], len(expected[pid]) - 1)
            a, b = stock.get(pid, {}), projection.get(pid, {})
            return (a.get("stock"), a.get("version")) == pair == (b.get("stock_after"), b.get("version"))

        for i, pid in enumerate(products, 1):
            ids = [oid for oid, (p, _) in requests.items() if p == pid]
            statuses = Counter(reservations.get(o, {}).get("status") for o in ids)
            wanted = [{"RESERVED": 1}, {"RELEASED": 1}, {"REJECTED": 1},
                      {"RESERVED": 1}, {"RESERVED": 10, "REJECTED": 10}][i-1]
            ok = same_stock(pid) and statuses == wanted
            for oid in ids:
                row = reservations.get(oid, {})
                ok &= (row.get("product_id"), row.get("quantity")) == requests[oid]
                if row.get("status") == "REJECTED":
                    ok &= oid not in decisions and oid not in notices
                else:
                    ok &= decisions.get(oid, {}).get("payment_event", {}).get("data", {}).get("success") is (i != 2)
                    ok &= notices.get(oid, {}).get("success") is (i != 2)
            if i == 4:
                duplicates = [e["event_id"] for e in events[orders] if e["data"]["order_id"] in ids]
                ok &= sorted(Counter(duplicates).values()) == [1, 2] and set(duplicates) <= processed
                ok &= all(sum(e["data"]["order_id"] in ids for e in events[t]) == 1 for t in (results, payments))
            if i == 5:
                ok &= set(distribution) == {0, 1}
            history = [(e["after"]["version"], e["after"]["stock"])
                       for e in events[PRODUCTS_TOPIC] if e["after"]["product_id"] == pid]
            ok &= history == list(enumerate(expected[pid]))
            report(i, ok and settled, pid, dict(statuses), "CDC", history,
                   "view", projection.get(pid, {}).get("stock_after"), projection.get(pid, {}).get("version"))

        raw = defaultdict(list)
        for change in events[RESERVATIONS_TOPIC]:
            row = change["after"]
            raw[row["order_id"]].append((change["op"], row["status"]))
        expected_raw = {o: ([("c", "RESERVED"), ("u", "RELEASED")] if r["status"] == "RELEASED"
                            else [("c", r["status"])]) for o, r in reservations.items()}
        business = {e["data"]["order_id"]: e for e in events[results]}
        actual_updates = Counter((e["data"]["product_id"], e["data"]["version"], e["data"]["stock_after"])
                                 for e in events[updates])
        wanted_updates = Counter((p, v, n) for p, h in expected.items() for v, n in enumerate(h))
        cdc_ok = (raw == expected_raw and set(business) == set(reservations) == set(requests)
                  and all(business[o]["data"] == dict(order_id=o, product_id=r["product_id"],
                          success=r["status"] != "REJECTED") for o, r in reservations.items())
                  and actual_updates == wanted_updates and all(map(same_stock, products))
                  and all(e["event_id"] in projected for e in events[updates])
                  and all(len(events[t]) == minimum[t] for t in topics)
                  and len(before[3]) == len(after[3]) and before[4] == after[4])
        report(6, settled and cdc_ok and unchanged and all(checks), "CDC and projections")
        delivered = {e["data"]["order_id"]: e for e in events[payments]}
        paid = {o for o, r in reservations.items() if r["status"] != "REJECTED"}
        matched = sum(o in notices and o in decisions and o in business
                      and decisions[o]["source_event"] == business[o]
                      and decisions[o]["source_event_id"] == business[o]["event_id"]
                      and decisions[o]["payment_event"] == notices[o]["payload"] == e
                      and notices[o]["event_id"] == e["event_id"] and e["event_id"] in processed
                      for o, e in delivered.items())
        report(7, settled and matched == len(events[payments]) == 13
               and set(delivered) == set(decisions) == set(notices) == paid,
               "matched payment events", matched)
        if not all(checks):
            raise SystemExit(1)


if __name__ == "__main__":
    sys.exit(launch())
