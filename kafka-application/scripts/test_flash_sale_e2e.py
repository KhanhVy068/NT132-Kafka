"""UC02 integration checks. Run only via the isolated uc02 tools container."""
import argparse
import json
import os
import subprocess
import sys
import time
from uuid import uuid4

from load_testing import flash_sale_controller as ctl
from services.inventory import database as inventory, product_service
from services.payment import database as payment
from services.notification import database as notification


def check(ok, message):
    if not ok:
        raise RuntimeError("FAIL " + message)


def reconcile(run, total, stock):
    pid = run["product_id"]
    ids = {f"ORD-{run['run_id']}-{n}" for n in range(1, total + 1)}
    with inventory.get_connection() as db, payment.get_connection() as pay, notification.get_connection() as note:
        rows = db.execute("SELECT order_id, status, quantity FROM reservations WHERE product_id=%s",
                          (pid,)).fetchall()
        held = {r["order_id"] for r in rows if r["status"] == "RESERVED"}
        check(len(rows) == total and {r["order_id"] for r in rows} == ids and
              all(r["quantity"] == 1 and r["status"] in ("RESERVED", "REJECTED") for r in rows),
              "reservation ids or duplicates")
        check(len(held) == min(stock, total), "overselling or missing reservations")
        decisions = pay.execute("SELECT order_id, payment_event FROM payment_decisions WHERE product_id=%s",
                                (pid,)).fetchall()
        success = {r["order_id"]: r["payment_event"]["event_id"] for r in decisions
                   if r["payment_event"]["data"]["success"]}
        notices = note.execute("SELECT order_id, event_id, success FROM notifications WHERE order_id LIKE %s",
                               (f"ORD-{run['run_id']}-%",)).fetchall()
        check(len(decisions) == len(notices) == len(held) and set(success) == held and
              {r["order_id"]: r["event_id"] for r in notices if r["success"]} == success, "payments")
        check(db.execute("SELECT count(*) n FROM processed_events WHERE event_id=ANY(%s)",
                         (list(success.values()),)).fetchone()["n"] == len(held), "Inventory payment events")
        check(run["final_stock"] == stock-len(held) and run["inventory"]["version"] == len(held)
              and run["inventory"]["synced"], "final stock/version")
    print("Matched", total, "unique reservation ids,", len(held), "payments and notifications")


def case(label, stock, count, rate, stop=False):
    rid = "FS-TEST-" + label + "-" + uuid4().hex[:12]
    print("Starting", rid, stock, count, rate)
    with inventory.get_connection() as db:
        check(product_service.create_product(db, rid, stock), "new fixture")
    stopped = False
    last = 0

    def sample(row):
        nonlocal stopped, last
        if time.monotonic() - last >= 15 or row["status"] in ctl.FINAL:
            print(json.dumps({k: row[k] for k in ("status", "elapsed_seconds", "sent", "processed",
                  "pending_orders", "consumer_lag", "peak_lag", "producer_seconds", "avg_producer_rate",
                  "drain_seconds", "final_stock", "error")}))
            last = time.monotonic()
        if stop and not stopped and row["sent"] >= 10:
            try:
                ctl.start_flash_sale(rid, 1, run_id=rid+"-other")
            except ValueError as exc:
                check("active" in str(exc), "expected a busy session")
            else:
                raise RuntimeError("Concurrent session unexpectedly accepted")
            subprocess.run([sys.executable, "-m", "load_testing.flash_sale_controller",
                            "stop", "--run-id", rid], check=True, timeout=15, stdout=subprocess.DEVNULL)
            stopped = True

    row = ctl.start_flash_sale(rid, count, rate=rate, run_id=rid, on_sample=sample)
    check(row["status"] == ("STOPPED" if stop else "COMPLETED"), "terminal status")
    n = row["sent"]
    check((0 < n < count if stop else n == count) and n == row["attempted"] == row["processed"]
          and row["pending_orders"] == row["send_failed"] == row["unconfirmed"] == 0, "delivery")
    reconcile(row, n, stock)
    timeline = ctl.get_flash_sale_result(rid, timeline=True)["snapshots"]
    if stop:
        check(all(s["attempted"] == n for s in timeline if s["producer_ended_at"]), "stop boundary")
    print(label, "reconciled", "partition deliveries", [p["sent"] for p in row["partitions"]],
          "reserved/rejected", row["inventory"]["reserved"], row["inventory"]["rejected"])
    return row, timeline


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--large", action="store_true")
    args = parser.parse_args()
    check(os.environ["UC02_PROJECT"].startswith("nt132-kafka-test-") and
          os.environ["PAYMENT_MODE"] == "success", "use isolated test stack with Payment success")
    if args.large:
        case("TC07", 8000, 10000, 500)
        return
    first, _ = case("TC01", 100, 50, 100)
    second, _ = case("TC02", 100, 200, 500)
    lag, timeline = case("TC03", 30, 1000, 0)
    check(lag["peak_lag"] and any(s["consumer_lag"] and s["producer_ended_at"] for s in timeline)
          and lag["consumer_lag"] == 0, "TC03 lag growth and drain")
    case("TC04", 100, 500, 25, stop=True)
    counts = [p["sent"] for p in lag["partitions"]]
    check(sum(counts) == 1000 and len(counts) >= 2 and min(counts) > 0, "TC05 partitions")
    print("TC05 PASS", counts)
    history = {r["run_id"]: r for r in ctl.get_flash_sale_history()}
    check(history[first["run_id"]] == first and history[second["run_id"]] == second, "TC06 history")
    try:
        ctl.start_flash_sale(first["product_id"], 1, run_id=first["run_id"])
    except ValueError:
        pass
    else:
        raise RuntimeError("Duplicate run_id accepted")
    print("TC06 PASS")


if __name__ == "__main__":
    main()
