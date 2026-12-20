"""UC02: Kafka offsets are group-wide. Business counters are session scoped."""
from collections import Counter
from threading import Lock

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from config.kafka_config import BOOTSTRAP_SERVERS, GROUP_INVENTORY
from config.topics import TOPIC_ORDERS
from load_testing.flash_sale import order_prefix


class Delivery:
    def __init__(self):
        self.lock = Lock()
        self.events = Counter()
        self.partitions = Counter()

    def record(self, name, message):
        with self.lock:
            self.events[name] += 1
            if name == "acknowledged":
                self.partitions[message.partition()] += 1

    def read(self):
        with self.lock:
            c = self.events
            return dict(attempted=c["submitted"] + c["immediate_failures"],
                        sent=c["acknowledged"],
                        send_failed=c["delivery_failures"] + c["immediate_failures"],
                        unconfirmed=c["submitted"] - c["acknowledged"] - c["delivery_failures"],
                        flushing=bool(c["flushing"])), dict(self.partitions)


def partition_stats(bounds, commits, owners, sent, state):
    rows = []
    for p in sorted(set(bounds) | set(sent)):
        low, high = bounds.get(p, (None, None))
        offset = commits.get(p)
        lag = None
        if offset is not None and offset < 0:
            offset = None
        if None not in (low, high, offset) and low <= offset <= high:
            lag = high - offset
        rows.append(dict(partition=p, committed_offset=offset, log_end_offset=high,
                         low_offset=low, lag=lag, consumer_id=owners.get(p), sent=sent.get(p, 0)))
    total = sum(r["lag"] for r in rows) if rows and all(r["lag"] is not None for r in rows) else None
    return dict(group_state=state, consumer_lag=total, partitions=rows)


def get_partition_lag(sent=None, admin=None):
    """Read offsets without joining inventory-group or creating a missing topic."""
    sent = sent or {}
    try:
        admin = admin or AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        topic = admin.list_topics(timeout=3).topics[TOPIC_ORDERS]
        if topic.error or not topic.partitions:
            raise ValueError("Missing topic metadata")
        parts = [TopicPartition(TOPIC_ORDERS, p) for p in topic.partitions]

        def offsets(spec):
            return admin.list_offsets({tp: spec for tp in parts}, request_timeout=3)

        first = offsets(OffsetSpec.earliest())
        group = admin.describe_consumer_groups([GROUP_INVENTORY], request_timeout=3)[GROUP_INVENTORY]
        committed = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(GROUP_INVENTORY, parts)], request_timeout=3)[GROUP_INVENTORY]
        commits = {tp.partition: tp.offset for tp in committed.result(timeout=4).topic_partitions
                   if tp.topic == TOPIC_ORDERS and not tp.error}
        last = offsets(OffsetSpec.latest())
        description = group.result(timeout=4)
        owners = {tp.partition: m.member_id for m in description.members
                  for tp in m.assignment.topic_partitions if tp.topic == TOPIC_ORDERS}
        bounds = {tp.partition: (first[tp].result(timeout=4).offset, last[tp].result(timeout=4).offset)
                  for tp in parts}
        return partition_stats(bounds, commits, owners, sent, description.state.name)
    except Exception as exc:
        return dict(partition_stats({}, {}, {}, sent, "UNKNOWN"), kafka_error=type(exc).__name__)


def business(dbs, run_id, product, initial):
    inv, pay, note, view = dbs
    # Valid run ids contain only ASCII letters, digits and hyphens. Anchoring
    # the numeric suffix separates ORD-A-1 from ORD-A-2-1.
    pattern = f"^{order_prefix(run_id)}-[1-9][0-9]*$"
    row = inv.execute("""
        SELECT count(*) processed,
          count(*) FILTER (WHERE status='RESERVED') reserved,
          count(*) FILTER (WHERE status='REJECTED') rejected,
          count(*) FILTER (WHERE status='RELEASED') released,
          coalesce(sum(quantity) FILTER (WHERE status<>'REJECTED'),0) held_units,
          coalesce(sum(quantity) FILTER (WHERE status='RELEASED'),0) returned_units
        FROM reservations WHERE order_id ~ %s AND product_id=%s""", (pattern, product)).fetchone()
    stock = inv.execute("SELECT stock, version FROM products WHERE product_id=%s", (product,)).fetchone()
    projection = view.execute("SELECT stock_after AS stock, version FROM stock_levels WHERE product_id=%s",
                              (product,)).fetchone()
    payments = pay.execute("""
        SELECT count(*) FILTER (WHERE payment_event->'data'->>'success'='true') payment_success,
               count(*) FILTER (WHERE payment_event->'data'->>'success'='false') payment_failure
        FROM payment_decisions WHERE order_id ~ %s AND product_id=%s""", (pattern, product)).fetchone()
    notified = note.execute("SELECT count(*) n FROM notifications WHERE order_id ~ %s",
                            (pattern,)).fetchone()["n"]
    held = row["reserved"] + row["released"]
    return dict(**row, **payments, initial_stock=initial, current_stock=stock["stock"],
                version=stock["version"], stock_view=projection, synced=stock == projection,
                ever_reserved=held, notifications=notified,
                reservation_percent=percent(held, row["processed"]),
                rejection_percent=percent(row["rejected"], row["processed"]))


def percent(n, total):
    return round(n * 100 / total, 2) if total else None


def pending(sent, processed, unknown):
    return None if unknown or processed > sent else sent - processed


def settled(row, sent):
    return (row["processed"] == sent and row["synced"]
            and row["payment_success"] == row["reserved"]
            and row["payment_failure"] == row["released"]
            and row["notifications"] == row["ever_reserved"])


def payments_applied(dbs, run_id, product):
    """Only at the completion boundary: successful payments don't change RESERVED."""
    inv, pay, _, _ = dbs
    ids = [r["event_id"] for r in pay.execute(
        """SELECT payment_event->>'event_id' AS event_id FROM payment_decisions
           WHERE order_id ~ %s AND product_id=%s""",
        (f"^{order_prefix(run_id)}-[1-9][0-9]*$", product))]
    return not ids or inv.execute(
        "SELECT count(*) AS n FROM processed_events WHERE event_id = ANY(%s)",
        (ids,)).fetchone()["n"] == len(ids)
