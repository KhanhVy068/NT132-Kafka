"""UC04 controller. Run from kafka-application/scripts on the selected stack."""
import argparse
import re
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

def require(condition, message):
    if not condition:
        raise RuntimeError(message)



ACTIONS = ("init","order","fault-on","fault-off","prepare","reset-offset","replay","status","history")

def host():
    cli = argparse.ArgumentParser(description="UC04")
    cli.add_argument("action",choices=ACTIONS)
    cli.add_argument("session",help="Mã phiên mới hoặc đã lưu, 1-16 chữ thường và số")
    args = cli.parse_args()
    require(re.fullmatch("[a-z0-9]{1,16}",args.session),"Mã phiên không hợp lệ.")
    root = Path(__file__).resolve().parent.parent
    if __package__:
        from .deployment import selection, host_env
    else:
        from deployment import selection, host_env
    PROJECT, filename, remote, dc = selection()
    if not (root / filename).is_file():
        raise RuntimeError("Missing " + filename)
    env = host_env(PROJECT, filename)
    def read(*args):
        return subprocess.check_output(dc + list(args), cwd=root, env=env, timeout=30).decode()
    cfg = json.loads(read("config", "--format", "json"))
    require(cfg["name"] == PROJECT, "Sai project.")
    running = set(read("ps", "--status", "running", "--services").split())
    needed = {"broker","connect","cdc-adapter","payment","inventory","stock-view",
              "notification","inventory-postgres","stock-view-postgres"}
    if remote:
        needed.discard("broker")
    require(not needed-running, "Thiếu dịch vụ: " + str(sorted(needed-running)))
    settings = {"DEMO_PROJECT": PROJECT, "EXPECTED_BOOTSTRAP":
                cfg["services"]["payment"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"]}
    for name, prefix, host_name in [("inventory","INVENTORY_DB_","inventory-postgres"),
                                     ("stock-view","STOCK_VIEW_DB_","stock-view-postgres")]:
        service = cfg["services"][name]["environment"]
        require(service[prefix+"HOST"] == host_name, "Sai host của " + name)
        for key in ("HOST","PORT","USER","PASSWORD","NAME"):
            settings[prefix+key] = str(service[prefix+key])

    bootstrap = ("import sys,os,json; env,code,args=json.load(sys.stdin);"
                 "os.environ.update(env); ns={'__name__':'uc04'};"
                 "exec(compile(code,'uc04_controller.py','exec'),ns); ns['demo'](**args)")
    command = dc + ["exec","-T","payment","python","-Bu","-X","utf8","-c",bootstrap]
    payload = json.dumps([settings,Path(__file__).read_text(encoding="utf-8"),vars(args)])
    return subprocess.run(command,cwd=root,env=env,input=payload.encode(),timeout=210).returncode


def demo(action, session):
    from psycopg.types.json import Jsonb
    require(action in ACTIONS and re.fullmatch("[a-z0-9]{1,16}",session),"Sai lệnh hoặc mã phiên.")
    from contextlib import ExitStack
    from confluent_kafka import TopicPartition as TP
    from common.kafka_client import (create_consumer, create_producer, deserialize_event,
                                     commit_message)
    from config.kafka_config import BOOTSTRAP_SERVERS
    from config.topics import TOPIC_INVENTORY_UPDATED as topic
    from services.inventory import database as inventory
    from services.inventory.product_service import create_product
    from services.order.producer import create_order, publish_order
    from services.payment.consumer import simulate_payment
    from services.payment.settings import PaymentSettings
    from services.stock_view import database as view
    require(BOOTSTRAP_SERVERS == os.environ["EXPECTED_BOOTSTRAP"] and topic == "inventory.updated", "Sai broker/topic.")
    os.environ.update(PGCONNECT_TIMEOUT="5", PGOPTIONS="-c statement_timeout=10000")

    with ExitStack() as stack:
        inv = stack.enter_context(inventory.get_connection())
        db = stack.enter_context(view.get_connection())
        # Mỗi lần gọi mở kết nối mới. Không cho phép fallback sang public.
        locked = db.execute("SELECT pg_try_advisory_lock(704, 4) AS ok").fetchone()
        require(locked["ok"],"Đang thực hiện lệnh UC04 khác.")
        with db.transaction():
            db.execute("CREATE SCHEMA IF NOT EXISTS uc04")
            db.execute("SET search_path TO uc04")
            require(db.execute("SELECT current_schema() AS s").fetchone()["s"]=="uc04","Sai schema.")
            for table in ("stock_levels","processed_events"):
                db.execute(f"CREATE TABLE IF NOT EXISTS uc04.{table} (LIKE public.{table} INCLUDING ALL)")
            db.execute("""CREATE TABLE IF NOT EXISTS sessions(
                sid text PRIMARY KEY, data jsonb NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS history(
                seq bigserial PRIMARY KEY, at timestamptz DEFAULT now(), sid text,
                action text, details jsonb)""")
        row = db.execute("SELECT data FROM sessions WHERE sid=%s",(session,)).fetchone()
        if action=="init":
            require(not row,"Phiên đã tồn tại, hãy dùng mã mới.")
            state = dict(run=uuid4().hex[:12],phase="NEW")
        else:
            require(row,"Chưa có phiên. Chạy init trước.")
            state = row["data"]
        run = state["run"]
        require(re.fullmatch("[a-f0-9]{12}",run),"Sai mã nội bộ.")
        pid, group = "RP-TEST-"+run, "uc04-replay-"+run
        print("Session:",session,"| Product:",pid,"| Group:",group)
        def report():
            src = inv.execute("SELECT stock,version FROM products WHERE product_id=%s",(pid,)).fetchone()
            dst = db.execute("SELECT stock_after,version FROM stock_levels WHERE product_id=%s",(pid,)).fetchone()
            return dict(phase=state["phase"], inventory=src, stock_view_uc04=dst,
                        partition=state.get("p"), event_offset=state.get("n"),
                        last_verified_commit=state.get("commit"))
        def save(phase):
            state["phase"]=phase
            with db.transaction():
                db.execute("""INSERT INTO sessions VALUES(%s,%s)
                    ON CONFLICT(sid) DO UPDATE SET data=excluded.data""",(session,Jsonb(state)))
                info=report()
                db.execute("INSERT INTO history(sid,action,details) VALUES(%s,%s,%s)",
                           (session,action,Jsonb(info)))
            print(json.dumps(info,ensure_ascii=False))
        if action=="status":
            print(json.dumps(report()))
            return
        if action=="history":
            for item in db.execute("SELECT at,action,details FROM history WHERE sid=%s ORDER BY seq",(session,)):
                print(json.dumps(item,default=str))
            return
        phase=state["phase"]
        allowed={"init":["NEW"],"order":["READY","ARMED"],"fault-on":["BASELINE"],
                 "fault-off":["ARMED","FAULTY"],"prepare":["OFF"],
                 "reset-offset":["PREPARED"],"replay":["RESET"]}
        require(phase in allowed[action],f"Không thể chạy {action} tại {phase}.")
        def consumer():
            return create_consumer(group, config_overrides={
                "enable.auto.commit":False, "enable.auto.offset.store":False,
                "auto.offset.reset":"error", "isolation.level":"read_committed"})
        c = consumer()
        stack.callback(c.close)
        def event_at(client, version, exact=None):
            end = time.monotonic()+60
            while time.monotonic()<end:
                m = client.poll(1)
                if m is None:
                    continue
                require(not m.error(), str(m.error()))
                if exact is not None:
                    require((m.partition(),m.offset()) == exact, "Không đọc đúng vị trí đã lưu.")
                if m.value() is None:
                    continue
                e = deserialize_event(m)
                d = e["data"]
                if d["product_id"] != pid:
                    continue
                require(d["version"]==version, "Version không khớp.")
                print(f"Kafka P{m.partition()} offset={m.offset()} v{version} stock={d['stock_after']}")
                return m,e
            raise TimeoutError("Không thấy StockUpdated sau 60s. Kiểm tra CDC và Consumer.")
        def committed(client,p):
            tp = client.committed([TP(topic,p)],timeout=10)[0]
            require(tp.error is None, str(tp.error))
            return tp.offset
        def check(a,b,v):
            source = inv.execute("SELECT stock,version FROM products WHERE product_id=%s",(pid,)).fetchone()
            local = db.execute("SELECT * FROM stock_levels WHERE product_id=%s",(pid,)).fetchone()
            print(f"Inventory={source['stock']} | Stock View UC04={local['stock_after']} | v{local['version']}")
            require((source['stock'],local['stock_after'],local['version'])==(a,b,v),"Sai trạng thái.")
            return local
        def apply(e):
            require(view.process_event(db,e)["updated"], "Stock View bỏ qua sự kiện.")

        if action in ("init","order"):
            parts = c.list_topics(timeout=10).topics[topic].partitions
            require(parts,"Thiếu partition.")
            c.assign([TP(topic,p,c.get_watermark_offsets(TP(topic,p),timeout=10)[1]) for p in parts])
            v = {"NEW":0,"READY":1,"ARMED":2}[phase]
            if action=="init":
                settings=PaymentSettings.from_env()
                ids=[]
                for i in (1,2):
                    for k in range(10000):
                        oid=f"{pid}-{i}-{k}"
                        if simulate_payment(oid,settings):
                            ids.append(oid)
                            break
                require(len(ids)==2,"Kiểm tra chế độ Payment.")
                state["ids"]=ids
                save("CREATING")
                require(create_product(inv,pid,100) is not None,"Trùng sản phẩm.")
            else:
                qty=2 if v==1 else 3
                check(100,100,0) if v==1 else check(98,98,1)
                save("SENDING")
                publish_order(create_producer(),create_order(pid,qty,order_id=state["ids"][v-1]))
            m,e=event_at(c,v)
            expected=[100,98,95][v]
            require(e["data"]["stock_after"]==expected,"Sai tồn kho nguồn.")
            projected=dict(e,data=dict(e["data"],stock_after=115)) if v==2 else e
            apply(projected)
            local=check(expected,115 if v==2 else expected,v)
            commit_message(c,m)
            p,n=m.partition(),m.offset()
            require(committed(c,p)==n+1,"Commit không khớp.")
            state.update(p=p,n=n,commit=n+1)
            if v==1:
                state["snapshot"]=[local["stock_after"],local["version"],local["updated_at"].isoformat()]
            if v==2:
                state["event"]=e
            save(["READY","BASELINE","FAULTY"][v])
            return
        if action=="fault-on":
            save("ARMED")
            return
        if action=="fault-off" and phase=="ARMED":
            save("BASELINE")
            return
        e,p,n=state["event"],state["p"],state["n"]
        require(e["data"]["product_id"]==pid and e["data"]["version"]==2,"Sai sự kiện.")
        def read_original(position=n):
            low,high=c.get_watermark_offsets(TP(topic,p),timeout=10)
            require(low<=n<high,"Offset đã hết hạn, tạo phiên mới.")
            c.assign([TP(topic,p,position)])
            m,original=event_at(c,2,(p,n))
            require(original==e,"Sai sự kiện gốc.")
            return m,original
        if action=="fault-off":
            check(95,115,2)
            require(db.execute("SELECT 1 FROM processed_events WHERE event_id=%s",(e["event_id"],)).fetchone(),
                    "Thiếu dấu xử lý.")
            result=view.process_event(db,e)
            print(result)
            require(result["duplicate"],"Lỗi chống trùng.")
            save("OFF")
        elif action=="prepare":
            check(95,115,2)
            require(committed(c,p)==n+1,"Commit khác dự kiến.")
            read_original()
            with db.transaction():
                require(db.execute("""UPDATE stock_levels SET stock_after=%s,version=%s,updated_at=%s
                    WHERE product_id=%s AND version=2 AND stock_after=115""",
                    (*state["snapshot"],pid)).rowcount==1,"Sai bản sao.")
                require(db.execute("DELETE FROM processed_events WHERE event_id=%s",
                        (e["event_id"],)).rowcount==1,"Sai event_id.")
                check(95,98,1)
                save("PREPARED")
        elif action=="reset-offset":
            check(95,98,1)
            require(committed(c,p) in (n+1,n),"Sai vị trí trước reset.")
            read_original()
            result=c.commit(offsets=[TP(topic,p,n)],asynchronous=False)
            require(len(result)==1 and result[0].error is None and committed(c,p)==n,"Reset thất bại.")
            state["commit"]=n
            save("RESET")
        elif action=="replay":
            pos=committed(c,p)
            require(pos==n,"Offset đã thay đổi. Kiểm tra phiên trước khi tiếp tục.")
            m,original=read_original(pos)
            if pos==n:
                outcome=view.process_event(db,original)
                require(outcome["updated"] or outcome["duplicate"],"Không cập nhật được.")
                check(95,95,2)
                commit_message(c,m)
            require(committed(c,p)==n+1,"Commit sau replay thất bại.")
            check(95,95,2)
            rows=inv.execute("SELECT order_id FROM reservations WHERE product_id=%s",(pid,)).fetchall()
            require(len(rows)==2 and {r["order_id"] for r in rows}==set(state["ids"]),"Sai số đơn.")
            state["commit"]=n+1
            save("DONE")
            print(f"PASS UC04 | 2 đơn | P{p} | {n+1} -> {n} -> {n+1} | tồn 95")


if __name__=="__main__":
    raise SystemExit(host())
