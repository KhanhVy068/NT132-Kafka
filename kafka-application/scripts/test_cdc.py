"""Real CDC smoke test. Run from the host: python -m scripts.test_cdc."""

import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
PROJECT = "nt132-cdc-e2e"
ENV_FILE = ROOT / ".env.cdc-test"
FILES = ("docker-compose.yml", "docker-compose.local.yml", "docker-compose.cdc.yml",
         "docker-compose.cdc.local.yml")


def compose(*args, capture=False):
    command = ["docker", "compose", "--progress", "quiet", "--env-file", ENV_FILE.name, "-p", PROJECT]
    for file in FILES:
        command.extend(["-f", file])
    # Test volumes, credentials and endpoints always belong to this local project.
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("COMPOSE_", "INVENTORY_DB_", "STOCK_VIEW_DB_", "CDC_", "LOCAL_POSTGRES_",
         "LOCAL_STOCK_VIEW_", "DOCKER_INVENTORY_", "DOCKER_STOCK_VIEW_", "KAFKA_BOOTSTRAP_"))}
    env["MSYS2_ARG_CONV_EXCL"] = "*"  # Preserve container paths with MSYS Python + docker.exe.
    result = subprocess.run(command + list(args), cwd=ROOT, env=env, check=True,
                            stdout=subprocess.PIPE if capture else None, text=True)
    return result.stdout.strip() if capture else None


def sql(service, query):
    cmd = ('exec psql -XqtA -v ON_ERROR_STOP=1 -U "$INVENTORY_DB_USER" -d "$POSTGRES_DB"'
           if service == "inventory-postgres" else
           'exec psql -XqtA -v ON_ERROR_STOP=1 -U "$STOCK_VIEW_DB_USER" -d "$STOCK_VIEW_DB_NAME"')
    return compose("exec", "-T", service, "sh", "-c", cmd + ' -c "$1"', "sh", query, capture=True)


def wait_for_row(product, expected):
    deadline = monotonic() + 120
    last = None
    while monotonic() < deadline:
        if sql("stock-view-postgres", "SELECT to_regclass('public.cdc_products') IS NOT NULL") == "t":
            last = sql("stock-view-postgres",
                       f"SELECT stock,version FROM public.cdc_products WHERE product_id='{product}'")
            if last == expected:
                print(f"Target {product}: {last or '(deleted)'}", flush=True)
                return
        sleep(1)
    raise TimeoutError(f"Target {product}: expected {expected!r}, last read {last!r}")


def check_status():
    status = json.loads(compose("exec", "-T", "connect", "curl", "-fsS",
                                "http://localhost:8083/connectors/nt132-products/status", capture=True))
    if (status["connector"]["state"], [t["state"] for t in status["tasks"]]) != ("RUNNING", ["RUNNING"]):
        raise RuntimeError(f"Unexpected connector/task status: {status}")
    print("Connector and task 0 RUNNING", flush=True)


def observe(product, snapshot_product):
    # This branch runs inside the app container, using the repository's pinned client.
    from confluent_kafka import TopicPartition
    from common.kafka_client import create_consumer
    from services.stock_view.cdc import TOPIC, apply_message, decode
    from services.stock_view.database import get_connection

    expected = [(product, "c", 12), (product, "u", 8), (product, "u", 6),
                (product, "d", None), (product, "tombstone", None)]
    if snapshot_product != "-":
        expected.insert(0, (snapshot_product, "r", 4))
    observer = create_consumer("nt132-cdc-observer-" + uuid4().hex, config_overrides={
        "isolation.level": "read_committed", "enable.auto.commit": False})
    try:
        observer.assign([TopicPartition(TOPIC, 0, 0)])
        deadline = monotonic() + 90
        replay = None
        while expected and monotonic() < deadline:
            msg = observer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            op, key, row = decode(msg)
            if key != product and (snapshot_product == "-" or key != snapshot_product):
                continue
            actual = (key, op, row["stock"] if op in ("r", "c", "u") else None)
            if actual != expected.pop(0):
                raise AssertionError(f"Unexpected Kafka event {actual}")
            print(f"Kafka {TOPIC}[0] offset={msg.offset()} {actual}", flush=True)
            if key == product and op == "c":
                replay = msg
        if expected:
            raise TimeoutError(f"Missing Kafka events {expected}")
        with get_connection() as conn:
            if not apply_message(conn, replay)[2]:
                raise AssertionError("Replay of INSERT after DELETE was not rejected")
    finally:
        observer.close()


def run():
    if not ENV_FILE.exists():
        with ENV_FILE.open("x", encoding="ascii") as env:
            for key in ("CDC_DB_PASSWORD", "INVENTORY_DB_PASSWORD", "STOCK_VIEW_DB_PASSWORD",
                        "LOCAL_POSTGRES_ADMIN_PASSWORD"):
                print(f"{key}={secrets.token_hex(24)}", file=env)
            print("CDC_CONNECT_PORT=18083\nLOCAL_STOCK_VIEW_DB_PORT=15433", file=env)
    print(f"Starting PostgreSQL and Kafka in {PROJECT}...", flush=True)
    compose("config", "--quiet")
    compose("up", "-d", "--wait", "inventory-postgres", "stock-view-postgres", "broker")
    compose("exec", "-T", "broker", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
            "broker:9092", "--list")
    product = "cdc-" + uuid4().hex
    snapshot_product = "-"
    source = "inventory-postgres"
    if sql(source, "SELECT count(*) FROM pg_replication_slots WHERE slot_name='nt132_products_slot'") == "0":
        snapshot_product = "snapshot-" + uuid4().hex
        sql(source, f"INSERT INTO products(product_id,stock) VALUES ('{snapshot_product}',4)")
    print("Starting Connect, registration job and CDC consumer...", flush=True)
    compose("up", "--build", "-d", "cdc-consumer")
    check_status()
    if snapshot_product != "-":
        wait_for_row(snapshot_product, "4|0")
    sql(source, f"INSERT INTO products(product_id,stock) VALUES ('{product}',12)")
    wait_for_row(product, "12|0")
    sql(source, f"UPDATE products SET stock=8, version=1 WHERE product_id='{product}'")
    wait_for_row(product, "8|1")

    print("Testing recovery with a source write while Connect is stopped...", flush=True)
    compose("stop", "cdc-consumer", "connect")
    sql(source, f"UPDATE products SET stock=6, version=1 WHERE product_id='{product}'")
    compose("restart", "broker", "inventory-postgres", "stock-view-postgres")
    compose("up", "-d", "--wait", "broker", "inventory-postgres", "stock-view-postgres", "connect")
    # Registration and source offsets must survive the restart without a new PUT.
    deadline = monotonic() + 90
    while True:
        try:
            check_status()
            break
        except (RuntimeError, subprocess.CalledProcessError):
            if monotonic() >= deadline:
                raise
            sleep(2)
    compose("start", "cdc-consumer")
    wait_for_row(product, "6|1")
    sql(source, f"DELETE FROM products WHERE product_id='{product}'")
    wait_for_row(product, "")
    compose("exec", "-T", "cdc-consumer", "python", "-m", "scripts.test_cdc",
            "observe", product, snapshot_product)
    wait_for_row(product, "")
    print("CDC E2E passed. Test volumes and services are available for inspection.")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "observe":
        observe(*sys.argv[2:])
    else:
        run()
