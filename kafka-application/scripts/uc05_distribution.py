"""UC05 - Run under kafka-application/scripts using the selected Compose stack."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import time

SERVICES = ("notification", "inventory", "payment")


def need(ok, message):
    if not ok:
        raise RuntimeError(message)


def host():
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    for name in ("start", "stop"):
        sub.add_parser(name).add_argument("service", choices=SERVICES)
    for name in ("order", "status", "history"):
        parser = sub.add_parser(name)
        parser.add_argument("session", type=str.lower)
        if name != "history":
            parser.add_argument("case", type=str.lower)
        if name == "order":
            parser.add_argument("outcome", choices=["success", "failure"])
    sub.add_parser("check")
    args = vars(cli.parse_args())
    for k in ("session", "case"):
        if k in args:
            need(re.fullmatch("[a-z0-9]{1,12}", args[k]), "Use 1-12 letters or digits.")
    root = Path(__file__).resolve().parents[1]
    if __package__:
        from .deployment import selection, host_env
    else:
        from deployment import selection, host_env
    PROJECT, filename, remote, cmd = selection()
    if not (root / filename).is_file():
        raise RuntimeError("Missing " + filename)
    env = host_env(PROJECT, filename)
    def read(*params):
        return subprocess.check_output(cmd+list(params), cwd=root, env=env, timeout=40)

    cfg = json.loads(read("config", "--format", "json"))
    need(cfg["name"] == PROJECT, "Wrong project")
    print("Project:", PROJECT, flush=True)
    if args["action"] in ("start", "stop"):
        service = args["service"]
        need(len(read("ps","-a","-q",service).split()) == 1,
             "Expected exactly one existing container for "+service)
        read(args["action"], service)
        print(read("ps", "-a", service).decode())
        return
    active = read("ps", "--services", "--status", "running").decode().split()
    need({"stock-view","inventory-postgres","cdc-adapter","connect"} <= set(active)
         and (remote or "broker" in active),
         "Check broker, PostgreSQL, Connect, CDC Adapter and Stock View.")
    if args["action"] == "order":
        need("inventory" in active, "Inventory must be running to reserve stock.")
    settings = {"DEMO_PROJECT": PROJECT, "EXPECTED_BOOTSTRAP":
                cfg["services"]["stock-view"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"]}
    for service in SERVICES:
        values = cfg["services"][service]["environment"]
        prefix = service.upper()+"_DB_"
        need(values[prefix+"HOST"] == "inventory-postgres", "Unexpected database host")
        for key in ("HOST","PORT","NAME","USER","PASSWORD"):
            settings[prefix+key] = str(values[prefix+key])
        if service=="payment":
            for key in ("PAYMENT_MODE","PAYMENT_SEED","PAYMENT_SUCCESS_RATE"):
                if key in values:
                    settings[key] = str(values[key])
    args["active"] = active
    code = Path(__file__).read_text(encoding="utf-8-sig")
    bootstrap = ("import sys,json,os; env,src,args=json.load(sys.stdin); os.environ.update(env);"
                 "ns={'__name__':'uc05'}; exec(compile(src,'uc05_distribution.py','exec'),ns);"
                 "ns['run'](**args)")
    subprocess.run(cmd+["exec","-T","stock-view","python","-Bu","-X","utf8","-c",bootstrap],
                   input=json.dumps([settings,code,args]).encode(),cwd=root,env=env,
                   check=True,timeout=135)


def run(action, active, session="", case="", outcome=None):
    from common.kafka_client import create_producer
    from config.kafka_config import BOOTSTRAP_SERVERS
    from services.inventory import database as inventory
    from services.inventory.product_service import create_product
    from services.notification import database as notifications
    from services.order.producer import create_order, publish_order
    from services.payment import database as payments
    from services.payment.consumer import simulate_payment
    from services.payment.settings import PaymentSettings

    need(BOOTSTRAP_SERVERS == os.environ["EXPECTED_BOOTSTRAP"],"Unexpected Kafka broker")
    settings = PaymentSettings.from_env()
    os.environ.update(PGOPTIONS="-c statement_timeout=5000")
    with inventory.get_connection() as inv, payments.get_connection() as pay, notifications.get_connection() as note:
        if action=="check":
            for db, table in [(inv,"products"),(inv,"reservations"),(inv,"processed_events"),
                              (pay,"payment_decisions"),(note,"notifications")]:
                db.execute("SELECT 1 FROM "+table+" LIMIT 1")
            print("DB read OK | Payment mode:", settings.mode, "| success_rate:", settings.success_rate)
            print("Active:", ", ".join(active))
            need(set(SERVICES)<=set(active), "Restore missing services.")
            need(settings.mode=="random" and 0<settings.success_rate<1,
                 "This exercise needs both payment outcomes. Check Payment settings.")
            return
        prefix = "UC05-"+session+"-"
        pid = prefix+case
        if action=="order":
            target = outcome=="success"
            oid = next((s for i in range(10000) if simulate_payment(
                s:=f"{pid}-{i}", settings)==target), None)
            need(oid, "Cannot obtain requested result in current Payment mode.")
            producer = create_producer()
            need(create_product(inv,pid,100) is not None, "Existing case. Use status or a new case.")
            print("Sending", oid, "| requested:",outcome, flush=True)
            publish_order(producer,create_order(pid,5,order_id=oid))

        def inspect(product):
            row=inv.execute("""SELECT p.stock,r.order_id,r.status FROM products p
                LEFT JOIN reservations r USING(product_id) WHERE p.product_id=%s""",(product,)).fetchall()
            need(len(row)==1,"Unknown case or multiple orders for this product.")
            item=row[0]
            result=dict(product=product,**item,payment="WAIT",inventory="WAIT",notification="WAIT")
            if not item["order_id"]:
                return result
            payment=pay.execute("SELECT payment_event FROM payment_decisions WHERE order_id=%s",
                                (item["order_id"],)).fetchone()
            if not payment:
                return result
            event=payment["payment_event"]
            eid=event["event_id"]
            ok=event["data"]["success"]
            result.update(payment="SUCCESS" if ok else "FAILURE",event_id=eid)
            if inv.execute("SELECT 1 FROM processed_events WHERE event_id=%s",(eid,)).fetchone():
                result["inventory"]="OK" if (item["stock"],item["status"])==(
                    (95,"RESERVED") if ok else (100,"RELEASED")) else "CHECK"
            receipt=note.execute("SELECT event_id,payload,success FROM notifications WHERE order_id=%s",
                                 (item["order_id"],)).fetchone()
            if receipt:
                result["notification"]="OK" if (receipt["event_id"],receipt["payload"],receipt["success"])==(
                    eid,event,ok) else "CHECK"
            return result

        if action=="history":
            for r in inv.execute("SELECT product_id FROM products WHERE product_id LIKE %s ORDER BY created_at",
                                 (prefix+"%",)):
                print(json.dumps(inspect(r["product_id"])))
            return
        deadline=time.monotonic()+60
        while True:
            item=inspect(pid)
            if action=="status":
                print(json.dumps(item))
                return
            if "payment" not in active:
                ready=item["status"]=="RESERVED" and item["payment"]=="WAIT" and item["stock"]==95
            else:
                ready=(item["payment"]==outcome.upper() and item["inventory"]=="OK"
                       and item["notification"]==("OK" if "notification" in active else "WAIT"))
            if ready or time.monotonic()>deadline:
                print(json.dumps(item))
                need(ready,"Timeout or unexpected result. Check status; do not resend.")
                return
            time.sleep(.5)


if __name__=="__main__":
    host()
