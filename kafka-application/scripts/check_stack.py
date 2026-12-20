"""Read-only checks. Sent over stdin to running containers by stack.sh."""
import json
import os
import sys
from urllib.request import urlopen


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def broker():
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import AdminClient, OffsetSpec
    from config.kafka_config import BOOTSTRAP_SERVERS
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    metadata = admin.list_topics(timeout=6)
    wanted = ("orders.created", "inventory.results", "inventory.updated", "payments.results",
              "nt132_inventory.public.products", "nt132_inventory.public.reservations")
    for name in wanted:
        info = metadata.topics.get(name)
        require(info and not info.error and info.partitions, "Missing topic " + name)
    # Fetch offsets from the advertised leader, not just the bootstrap connection.
    for future in admin.list_offsets({TopicPartition(t, 0): OffsetSpec.latest() for t in wanted},
                                     request_timeout=5).values():
        future.result(timeout=6)
    print("Kafka reachable, six topics available")


def ready():
    from confluent_kafka.admin import AdminClient
    from config.kafka_config import GROUP_INVENTORY, GROUP_NOTIFICATION, GROUP_PAYMENT, GROUP_STOCK_VIEW

    with urlopen("http://connect:8083/connectors/nt132-inventory/status", timeout=5) as response:
        status = json.load(response)
    require(status["connector"]["state"] == "RUNNING" and
            [(t["id"], t["state"]) for t in status["tasks"]] == [(0, "RUNNING")],
            "nt132-inventory or task 0 not running")
    print("nt132-inventory and task 0 RUNNING")
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topics = admin.list_topics(timeout=8).topics
    for table in ("products", "reservations"):
        name = "nt132_inventory.public." + table
        require(name in topics and topics[name].partitions, "Missing CDC topic " + name)
    for name in ("orders.created", "inventory.results", "inventory.updated", "payments.results"):
        require(name in topics, "Missing " + name)
        parts = topics[name].partitions
        require(set(parts) == {0, 1} and all(len(p.replicas) == 1 and p.leader in p.isrs
                                             for p in parts.values()), name + ": expected P0/P1 RF1 with ISR")
    print("4 topics: P0/P1 RF1, leaders in ISR")
    expected = {
        GROUP_INVENTORY: {"orders.created", "payments.results"},
        GROUP_NOTIFICATION: {"payments.results"}, GROUP_PAYMENT: {"inventory.results"},
        GROUP_STOCK_VIEW: {"inventory.updated"},
        os.getenv("GROUP_CDC_ADAPTER", "nt132-cdc-adapter-group"):
            {"nt132_inventory.public.products", "nt132_inventory.public.reservations"},
    }
    require(len(expected) == 5, "Consumer group names must be distinct")
    for group, future in admin.describe_consumer_groups(list(expected), request_timeout=8).items():
        state = future.result(timeout=10)
        actual = {(tp.topic, tp.partition) for member in state.members
                  for tp in member.assignment.topic_partitions}
        wanted = {(topic, p) for topic in expected[group] for p in topics[topic].partitions}
        require(state.state.name == "STABLE" and state.members and actual == wanted,
                f"{group}: {state.state.name}, incomplete assignments or inactive")
        print(group, "Stable", len(state.members), "members", len(actual), "partitions")


def database(service):
    from importlib import import_module
    os.environ.update(PGCONNECT_TIMEOUT="5", PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=5000")
    module = import_module(f"services.{service}.database")
    with module.get_connection() as db:
        tables = {"inventory": ["products", "reservations", "processed_events", "consumer_errors", "outbox_events"],
                  "payment": ["payment_decisions"], "notification": ["notifications"],
                  "stock_view": ["stock_levels", "processed_events"]}[service]
        for table in tables:
            db.execute(f"SELECT * FROM public.{table} LIMIT 0")
            require(db.execute("SELECT has_table_privilege(current_user,%s,'INSERT') AS ok",
                               (table,)).fetchone()["ok"], "Missing INSERT on " + table)
        if service == "inventory":
            db.execute("SELECT product_name, image_url, is_active, created_at, updated_at FROM products LIMIT 0")
            require(db.execute("""SELECT current_setting('wal_level')='logical'
                AND (SELECT relreplident='f' FROM pg_class WHERE oid='public.products'::regclass)
                AND EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='nt132_products_slot' AND active)
                AND (SELECT count(*)=2 FROM pg_publication_tables WHERE pubname='nt132_inventory_pub'
                     AND schemaname='public' AND tablename IN ('products','reservations')) AS ok""").fetchone()["ok"],
                    "Check logical WAL, replica identity, publication and slot")
        print(db.info.dbname, db.info.user, "connected", file=sys.stderr)
        if service in ("inventory", "stock_view"):
            column = "stock" if service == "inventory" else "stock_after"
            rows = db.execute(f"""SELECT product_id, {column} AS stock, version FROM {tables[0]}
                WHERE product_id ~ '^P(0[1-9]|10)$' ORDER BY product_id""").fetchall()
            require(len(rows) == 10, f"{service}: found {len(rows)}/10 demo products")
            print([(r["product_id"], r["stock"], r["version"]) for r in rows])


if __name__ == "__main__":
    try:
        if sys.argv[1] == "broker":
            broker()
        elif sys.argv[1] == "ready":
            ready()
        else:
            database(sys.argv[1])
    except Exception as exc:
        detail = str(exc) if type(exc) is RuntimeError else type(exc).__name__
        sys.exit(f"Check {sys.argv[1]} failed: {detail}")
