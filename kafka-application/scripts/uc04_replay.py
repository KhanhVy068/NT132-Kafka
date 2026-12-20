"""UC04: chạy từ kafka-application bằng python scripts/uc04_replay.py.
Theo cấu hình triển khai. Dùng nhóm Kafka mới và bảng PG tạm theo phiên.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

WAIT = "UC04_NEXT"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def pause(label):
    print("\n>>> " + label)
    print(WAIT, flush=True)
    require(sys.stdin.readline().strip() == "next", "Đã dừng bài thực hành.")


def host():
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
    # Giống scripts/test_e2e.py: gửi cấu hình qua stdin, dùng đúng Python của Payment.
    bootstrap = ("import sys,os,json; env,code=json.loads(sys.stdin.readline());"
                 "os.environ.update(env); ns={'__name__':'uc04'};"
                 "exec(compile(code,'uc04_replay.py','exec'),ns);ns['demo']()")
    command = dc + ["exec", "-T", "payment", "python", "-Bu", "-X", "utf8", "-c", bootstrap]
    with subprocess.Popen(command, cwd=root, env=env, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True, encoding="utf-8") as proc:
        try:
            proc.stdin.write(json.dumps([settings, Path(__file__).read_text(encoding="utf-8")])+"\n")
            proc.stdin.flush()
            for line in proc.stdout:
                if line.strip() == WAIT:
                    if input("Enter để tiếp tục, q để thoát: ").strip().lower() == "q":
                        break
                    proc.stdin.write("next\n")
                    proc.stdin.flush()
                else:
                    print(line, end="", flush=True)
        finally:
            proc.stdin.close()
        return proc.wait(timeout=30)


def demo():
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
    run = uuid4().hex[:12]
    pid, group = "RP-TEST-"+run, "uc04-replay-"+run
    settings = PaymentSettings.from_env()
    # Chọn 2 mã đơn mà Payment mô phỏng sẽ chấp nhận. Không đổi cấu hình.
    def order_id(i):
        for k in range(10000):
            candidate = f"{pid}-{i}-{k}"
            if simulate_payment(candidate, settings):
                return candidate
        raise RuntimeError("Không chọn được đơn thanh toán thành công. Kiểm tra Payment.")
    ids = [order_id(1),order_id(2)]
    print("Project:", os.environ["DEMO_PROJECT"], "| Sản phẩm:", pid, "| Group:", group)
    with ExitStack() as stack:
        inv = stack.enter_context(inventory.get_connection())
        db = stack.enter_context(view.get_connection())
        # Chỉ truy cập bảng tạm cho logic chiếu dữ liệu, không fallback sang public.
        db.execute("CREATE TEMP TABLE stock_levels (LIKE public.stock_levels INCLUDING ALL)")
        db.execute("CREATE TEMP TABLE processed_events (LIKE public.processed_events INCLUDING ALL)")
        db.execute("SET search_path TO pg_temp")
        def consumer():
            return create_consumer(group, config_overrides={
                "enable.auto.commit":False, "enable.auto.offset.store":False,
                "auto.offset.reset":"error", "isolation.level":"read_committed"})
        c = consumer()
        stack.callback(c.close)
        parts = c.list_topics(timeout=10).topics[topic].partitions
        require(parts, "Topic chưa có partition.")
        # Chỉ quan sát sự kiện mới, trước khi tạo sản phẩm.
        start = [TP(topic,p,c.get_watermark_offsets(TP(topic,p),timeout=10)[1]) for p in parts]
        c.assign(start)
        producer = create_producer()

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
        def send(i,qty):
            publish_order(producer,create_order(pid,qty,order_id=ids[i]))
            print("Đã phát",ids[i],"x",qty)

        pause("1. Tạo sản phẩm 100 chiếc, đặt 2 chiếc và lưu mốc 98.")
        require(create_product(inv,pid,100) is not None,"Trùng mã.")
        m,e = event_at(c,0)
        apply(e)
        commit_message(c,m)
        send(0,2)
        m,e = event_at(c,1)
        apply(e)
        commit_message(c,m)
        snapshot = check(98,98,1)

        pause("2. Bật lỗi cho bảng tạm, đặt thêm 3 chiếc.")
        send(1,3)
        m,e = event_at(c,2)
        p,n = m.partition(),m.offset()
        require(e["data"]["stock_after"]==95,"Sự kiện nguồn không đúng.")
        # Lỗi chỉ xảy ra ở bản sao trong RAM trước khi ghi Stock View tạm.
        faulty = dict(e,data=dict(e["data"],stock_after=115))
        apply(faulty)
        commit_message(c,m)
        require(committed(c,p)==n+1,"Chưa commit.")
        check(95,115,2)
        print(f"Offset tiếp theo = {n+1}. event_id = {e['event_id']}")
        c.unassign()
        pause("3. Tắt lỗi. Thử ghi lại sự kiện đúng khi chưa khôi phục dữ liệu.")
        result = view.process_event(db,e)
        print("Kết quả kiểm tra trùng:",result)
        require(result["duplicate"],"Thiếu dấu xử lý sự kiện.")
        check(95,115,2)

        pause("4. Chuẩn bị dữ liệu. Phục hồi bản sao v1 và bỏ đúng dấu xử lý v2.")
        with db.transaction():
            require(db.execute("UPDATE pg_temp.stock_levels SET stock_after=%s,version=%s,updated_at=%s WHERE product_id=%s AND version=2",
                               (snapshot["stock_after"],snapshot["version"],snapshot["updated_at"],pid)).rowcount==1,"Sai bản sao.")
            require(db.execute("DELETE FROM pg_temp.processed_events WHERE event_id=%s",
                               (e["event_id"],)).rowcount==1,"Không tìm thấy event_id.")
        check(95,98,1)

        pause(f"5. Reset offset của riêng {group}, P{p}, từ {n+1} về {n}.")
        require(group.startswith("uc04-replay-") and committed(c,p)==n+1,"Sai group hoặc vị trí.")
        low,high = c.get_watermark_offsets(TP(topic,p),timeout=10)
        require(low<=n<high,"Sự kiện đã hết retention.")
        # Gán thủ công, không join nhóm. Chỉ commit lại offset đích.
        c.assign([TP(topic,p,n)])
        reset = c.commit(offsets=[TP(topic,p,n)],asynchronous=False)
        require(len(reset)==1 and reset[0].error is None and committed(c,p)==n,"Reset thất bại.")
        c.unassign()
        print("Đã kiểm chứng committed offset =",n)

        pause("6. Mở Consumer mới cùng nhóm và đọc lại từ offset đã lưu trên broker.")
        replay = consumer()
        stack.callback(replay.close)
        pos = committed(replay,p)
        require(pos==n,"Sai offset trước replay.")
        replay.assign([TP(topic,p,pos)])
        again,correct = event_at(replay,2,(p,n))
        require(correct==e, "Sự kiện đọc lại khác bản gốc.")
        apply(correct)
        commit_message(replay,again)
        require(committed(replay,p)==n+1,"Commit sau replay thất bại.")
        check(95,95,2)
        rows = inv.execute("SELECT order_id FROM reservations WHERE product_id=%s",(pid,)).fetchall()
        require({r["order_id"] for r in rows}==set(ids) and len(rows)==2,"Sai số đơn.")
        require(view.process_event(db,correct)["duplicate"],"Chống trùng không hoạt động.")
        print(f"PASS UC04 | 2 đơn | P{p} | offset {n+1} -> {n} -> {n+1} | tồn 95")
        print("Bảng tạm tự đóng. Sản phẩm, đơn và lịch sử Kafka ở project thử nghiệm vẫn được giữ.")


if __name__=="__main__":
    raise SystemExit(host())
