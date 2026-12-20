"""Bounded UC03 load and independent per-order reconciliation in the tools container."""
import json
import os
import re
import sys

from load_testing import flash_sale_controller as ctl
from services.inventory import database as inventory, product_service
from services.payment import database as payment
from services.notification import database as notification
from scripts.test_flash_sale_e2e import check


def reconcile(rid, count, result):
    expected = {f"{rid}-{i}" for i in range(1, count+1)}
    with inventory.get_connection() as db, payment.get_connection() as pay, notification.get_connection() as note:
        rows = db.execute("SELECT order_id,status,quantity FROM reservations WHERE product_id=%s",
                          (rid,)).fetchall()
        decisions = pay.execute("SELECT order_id,payment_event FROM payment_decisions WHERE product_id=%s",
                                (rid,)).fetchall()
        notices = note.execute("SELECT order_id,event_id,success FROM notifications WHERE order_id LIKE %s",
                               (rid+"-%",)).fetchall()
        for records in (rows, decisions, notices):
            check(len(records) == count and {r["order_id"] for r in records} == expected, "order IDs")
        paid = {d["order_id"]: (d["payment_event"]["event_id"], d["payment_event"]["data"]["success"])
                for d in decisions}
        check(paid == {n["order_id"]: (n["event_id"], n["success"]) for n in notices}, "events")
        check(all(r["quantity"] == 1 and r["status"] ==
                  ("RESERVED" if paid[r["order_id"]][1] else "RELEASED") for r in rows), "holds")
        ids = [v[0] for v in paid.values()]
        check(db.execute("SELECT count(*) n FROM processed_events WHERE event_id=ANY(%s)",
                         (ids,)).fetchone()["n"] == count, "payment application")
        released = sum(not v[1] for v in paid.values())
        check(result["status"] == "COMPLETED" and result["sent"] == count and
              result["final_stock"] == released and result["inventory"]["synced"] and
              result["inventory"]["version"] == count + released, "settlement")
        print(json.dumps(dict(run=rid, matched=count, released=released, version=count+released,
                              peak=result["peak_lag"], rate=result["avg_producer_rate"],
                              elapsed=result["elapsed_seconds"])))


if __name__ == "__main__":
    rid = sys.argv[1]
    check(os.environ["UC02_PROJECT"].startswith("nt132-kafka-test-") and
          re.fullmatch("RB-TEST-(05|06)-[a-f0-9]{12}", rid), "test scope")
    count = 2000 if rid.startswith("RB-TEST-05-") else 100
    with inventory.get_connection() as db:
        check(product_service.create_product(db, rid, count), "fixture")
    reconcile(rid, count, ctl.start_flash_sale(rid, count, rate=200, run_id=rid, drain_timeout=300))
