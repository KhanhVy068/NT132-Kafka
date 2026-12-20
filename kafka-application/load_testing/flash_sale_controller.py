"""UC02 foreground worker and cross-process CLI. Use a job worker for start()."""
import argparse
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import math
import re
import time
from uuid import uuid4

from psycopg.types.json import Jsonb
from psycopg.errors import UniqueViolation
from confluent_kafka.admin import AdminClient
from config.kafka_config import BOOTSTRAP_SERVERS
from services.inventory import database as inventory, product_service
from services.payment import database as payment
from services.notification import database as notification
from services.stock_view import database as stock_view
from load_testing.flash_sale import run_flash_sale, _validate_options, order_prefix
from load_testing.flash_sale_metrics import (
    Delivery, get_partition_lag, business, pending, percent, settled, payments_applied,
)

FINAL = {"FAILED", "STOPPED", "COMPLETED"}


def validate(product_id, count, quantity, rate, run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,64}", run_id):
        raise ValueError("run_id: use 1-64 ASCII letters, digits or hyphens")
    if type(rate) not in (int, float) or not math.isfinite(rate) or rate < 0:
        raise ValueError("Invalid rate (0 = unlimited)")
    _validate_options(count, product_id, quantity, rate, run_id, 15, 30)


def get_flash_sale_status(run_id):
    with inventory.get_connection() as db:
        row = db.execute("SELECT status,snapshot FROM flash_sale_runs WHERE run_id=%s", (run_id,)).fetchone()
        if not row:
            raise ValueError("Unknown run_id")
        return dict(row["snapshot"], status=row["status"])


get_flash_sale_metrics = get_flash_sale_status


def get_flash_sale_history(limit=50):
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("limit must be 1..1000")
    with inventory.get_connection() as db:
        return [dict(r["snapshot"], status=r["status"]) for r in db.execute(
            "SELECT status,snapshot FROM flash_sale_runs ORDER BY started_at DESC LIMIT %s", (limit,))]


def get_flash_sale_result(run_id, *, timeline=False):
    data = get_flash_sale_status(run_id)
    if timeline:
        with inventory.get_connection() as db:
            data["snapshots"] = [r["snapshot"] for r in db.execute(
                "SELECT snapshot FROM flash_sale_snapshots WHERE run_id=%s ORDER BY id", (run_id,))]
    return data


def stop_flash_sale(run_id):
    with inventory.get_connection() as db:
        db.execute("""UPDATE flash_sale_runs SET status='STOPPING'
                      WHERE run_id=%s AND status IN ('PENDING','RUNNING')""", (run_id,))
    return get_flash_sale_status(run_id)


class StopGate:
    """Serialize stop with short enqueue batches. No new batch after STOPPING commits."""
    def __init__(self, db, run_id):
        self.db, self.run_id = db, run_id
        self.until = 0
        self.batch = ExitStack()

    def close(self):
        self.batch.close()

    def is_set(self):
        if time.monotonic() >= self.until:
            self.close()
            self.batch.enter_context(self.db.transaction())
            row = self.db.execute("SELECT status FROM flash_sale_runs WHERE run_id=%s FOR SHARE",
                                  (self.run_id,)).fetchone()
            self.until = time.monotonic() + 0.02
            return row["status"] != "RUNNING"
        return False


def _produce(cfg, delivery):
    with inventory.get_connection() as db:
        gate = StopGate(db, cfg["run_id"])

        def progress(name, msg):
            if name == "flushing":
                gate.close()
            delivery.record(name, msg)

        try:
            return run_flash_sale(**cfg, progress=progress, stop_event=gate)
        finally:
            gate.close()


def _save(db, sample):
    with db.transaction():
        row = db.execute("SELECT status FROM flash_sale_runs WHERE run_id=%s FOR UPDATE",
                         (sample["run_id"],)).fetchone()
        if row["status"] == "STOPPING" and sample["status"] == "RUNNING":
            sample["status"] = "STOPPING"
        db.execute("UPDATE flash_sale_runs SET status=%s,snapshot=%s WHERE run_id=%s",
                   (sample["status"], Jsonb(sample), sample["run_id"]))
        db.execute("INSERT INTO flash_sale_snapshots(run_id,snapshot) VALUES (%s,%s)",
                   (sample["run_id"], Jsonb(sample)))


def _claim(db, cfg):
    with db.transaction():
        pid, rid = cfg["product_id"], cfg["run_id"]
        # Session lock lives on the monitoring connection until it closes. A
        # crashed worker cannot indefinitely occupy the unique active slot.
        if not db.execute("SELECT pg_try_advisory_lock(132, 502) AS acquired").fetchone()["acquired"]:
            raise ValueError("Another UC02 session is active")
        db.execute("""UPDATE flash_sale_runs SET status='FAILED',
            snapshot=snapshot || jsonb_build_object('status','FAILED','error','Worker disconnected',
                        'ended_at',clock_timestamp(),'pending_orders',NULL,'unconfirmed',NULL)
            WHERE status IN ('PENDING','RUNNING','STOPPING','DRAINING')""")
        product = product_service.get_product(db, pid)
        if not product or not product["is_active"]:
            raise ValueError("Product missing or inactive")
        if db.execute("SELECT 1 FROM reservations WHERE order_id ~ %s LIMIT 1",
                      (f"^{order_prefix(rid)}-[1-9][0-9]*$",)).fetchone():
            raise ValueError("Order prefix already used")
        base = dict(**cfg, target_orders=cfg["count"], product_name=product["product_name"],
                    initial_stock=product["stock"], started_at=datetime.now(timezone.utc).isoformat())
        try:
            db.execute("""INSERT INTO flash_sale_runs(run_id, product_id, status, snapshot)
                          VALUES (%s,%s,'PENDING',%s)""", (rid, pid, Jsonb(base)))
        except UniqueViolation:
            raise ValueError("Duplicate run_id or another UC02 session is active") from None
    return base


def start_flash_sale(product_id, count, quantity=1, rate=0, run_id=None, *, drain_timeout=3600, on_sample=None):
    """Run until settled. Call from a worker, observe/stop from any other process."""
    if run_id is None:
        run_id = "FS-" + uuid4().hex
    validate(product_id, count, quantity, rate, run_id)
    if not math.isfinite(drain_timeout) or drain_timeout <= 0:
        raise ValueError("Invalid drain timeout")
    cfg = dict(product_id=product_id, count=count, quantity=quantity, rate=rate, run_id=run_id)
    with ExitStack() as stack:
        dbs = [stack.enter_context(m.get_connection()) for m in (inventory, payment, notification, stock_view)]
        db = dbs[0]
        admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        delivery = Delivery()
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        base = _claim(db, cfg)
        sample = base.copy()
        begin = time.monotonic()
        previous = (begin, 0, 0)
        peak = end = result = future = inventory_done = None
        try:
            while True:
                tick = time.monotonic()
                if future and future.done() and not result:
                    result = future.result()
                    end = datetime.fromisoformat(result.ended_at)
                counters, parts = delivery.read()
                if result:
                    counters["flushing"] = False
                kafka = get_partition_lag(parts, admin)
                inv = business(dbs, run_id, product_id, base["initial_stock"])
                now = datetime.now(timezone.utc)
                clock = time.monotonic()
                duration = clock - previous[0]
                sent, processed = counters["sent"], inv["processed"]
                lag = kafka["consumer_lag"]
                if lag is not None:
                    peak = max(peak or 0, lag)
                status = "DRAINING" if result else "RUNNING"
                failure = None
                drain = (now - end).total_seconds() if end else None
                if result:
                    if not inventory_done and not result.unconfirmed and processed == sent:
                        inventory_done = now
                    if result.error or result.failed or result.unconfirmed:
                        failure = "Producer delivery failed or unconfirmed"
                    elif settled(inv, sent) and payments_applied(dbs, run_id, product_id):
                        status = "STOPPED" if result.interrupted else "COMPLETED"
                    elif drain >= drain_timeout:
                        failure = "Timed out waiting for Inventory, payments, notifications or Stock View"
                if failure:
                    status = "FAILED"
                done = status in FINAL
                sample = dict(**base, **counters, **kafka, status=status, inventory=inv,
                              processed=processed, pending_orders=pending(sent, processed, counters["unconfirmed"]),
                              producer_rate=round((sent-previous[1])/duration, 2),
                              consumer_rate=round((processed-previous[2])/duration, 2),
                              producer_progress=percent(sent, count), processing_progress=percent(processed, sent)
                              if not counters["unconfirmed"] and processed <= sent else None,
                              peak_lag=peak, elapsed_seconds=round(clock-begin, 3),
                              sampled_at=now.isoformat(), producer_ended_at=result.ended_at if result else None,
                              producer_started_at=result.started_at if result else None,
                              producer_seconds=result.duration_seconds if result else None,
                              avg_producer_rate=result.acknowledged_per_second if result else None,
                              interrupted=result.interrupted if result else None,
                              ended_at=now.isoformat() if done else None,
                              inventory_ended_at=inventory_done.isoformat() if inventory_done else None,
                              drain_seconds=round(((inventory_done or now) - end).total_seconds(), 3) if end else None,
                              settlement_seconds=round(drain, 3) if end else None,
                              final_stock=inv["current_stock"] if done and not failure else None, error=failure)
                _save(db, sample)
                if on_sample:
                    on_sample(sample)
                if done:
                    return sample
                previous = clock, sent, processed
                if future is None:
                    future = pool.submit(_produce, cfg, delivery)
                delay = max(0, 1 - (time.monotonic() - tick))
                if result:
                    time.sleep(delay)
                else:
                    wait([future], timeout=delay)
        except BaseException as exc:
            if future and not future.done():
                stop_flash_sale(run_id)
                wait([future], timeout=50)
            counters, _ = delivery.read()
            sample.update(counters, pending_orders=None)
            sample.update(status="FAILED", error=type(exc).__name__, ended_at=datetime.now(timezone.utc).isoformat())
            _save(db, sample)
            raise


def emit(row):
    print(json.dumps(row, ensure_ascii=False, default=str), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("products")
    commands.add_parser("history").add_argument("--limit", type=int, default=50)
    start = commands.add_parser("start")
    start.add_argument("--product", dest="product_id", required=True)
    start.add_argument("--count", type=int, required=True)
    start.add_argument("--rate", type=float, default=0)
    start.add_argument("--quantity", type=int, default=1)
    start.add_argument("--run-id")
    start.add_argument("--drain-timeout", type=float, default=3600)
    for cmd in ("watch", "stop", "status", "result"):
        p = commands.add_parser(cmd)
        p.add_argument("--run-id", required=True)
        if cmd == "result":
            p.add_argument("--timeline", action="store_true")
    args = vars(parser.parse_args())
    command = args.pop("command")
    if command == "products":
        with inventory.get_connection() as db:
            emit(product_service.list_products(db, active_only=True))
    elif command == "start":
        result = start_flash_sale(**args, on_sample=emit)
        return int(result["status"] == "FAILED")
    elif command == "watch":
        while True:
            row = get_flash_sale_status(**args)
            emit(row)
            if row["status"] in FINAL:
                return int(row["status"] == "FAILED")
            time.sleep(1)
    else:
        emit({"history": get_flash_sale_history, "status": get_flash_sale_status,
              "result": get_flash_sale_result, "stop": stop_flash_sale}[command](**args))


if __name__ == "__main__":
    raise SystemExit(main())
