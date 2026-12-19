"""Mirror committed Debezium products records into the Stock View database."""

import json
import logging
from pathlib import Path
from time import sleep

from confluent_kafka import KafkaException
import psycopg

from common.kafka_client import commit_message, create_consumer
from services.stock_view.database import get_connection


TOPIC = "nt132_inventory.public.products"
GROUP = "nt132-products-mirror"
logger = logging.getLogger(__name__)


def decode(message):
    key = json.loads(message.key())
    product_id = key["product_id"]
    if not isinstance(product_id, str) or len(product_id) > 50:
        raise ValueError("Invalid products key")
    if message.value() is None:
        return "tombstone", product_id, None
    event = json.loads(message.value())
    source = event["source"]
    if (source["schema"], source["table"]) != ("public", "products"):
        raise ValueError("Unexpected source table")
    op = event["op"]
    if op not in ("r", "c", "u", "d"):
        raise ValueError(f"Unexpected products operation {op!r}")
    row = event["before" if op == "d" else "after"]
    if row["product_id"] != product_id:
        raise ValueError("Record key differs from row primary key")
    return op, product_id, row


def apply_message(conn, message):
    if message.topic() != TOPIC:
        raise ValueError("Unexpected CDC topic")
    op, product_id, row = decode(message)
    with conn.transaction():
        checkpoint = conn.execute(
            """
            INSERT INTO public.cdc_offsets AS c (topic, partition_id, last_offset)
            VALUES (%s, %s, %s)
            ON CONFLICT (topic, partition_id) DO UPDATE
            SET last_offset = EXCLUDED.last_offset
            WHERE c.last_offset < EXCLUDED.last_offset
            RETURNING last_offset
            """,
            (message.topic(), message.partition(), message.offset()),
        ).fetchone()
        if checkpoint and op == "d":
            conn.execute("DELETE FROM public.cdc_products WHERE product_id = %s", (product_id,))
        elif checkpoint and op != "tombstone":
            conn.execute(
                """
                INSERT INTO public.cdc_products (product_id, stock, version) VALUES (%s, %s, %s)
                ON CONFLICT (product_id) DO UPDATE
                SET stock = EXCLUDED.stock, version = EXCLUDED.version
                """,
                (product_id, row["stock"], row["version"]),
            )
    return op, product_id, checkpoint is None


def consume():
    with get_connection() as conn:
        conn.execute(Path(__file__).with_name("cdc_schema.sql").read_text(encoding="utf-8"))
        consumer = create_consumer(GROUP, config_overrides={
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "allow.auto.create.topics": False,
            "isolation.level": "read_committed",
        })
        try:
            consumer.subscribe([TOPIC])
            while True:
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                try:
                    op, product_id, duplicate = apply_message(conn, msg)
                    commit_message(consumer, msg)
                except Exception:
                    logger.error("Failed at %s[%s] offset=%s", TOPIC, msg.partition(), msg.offset())
                    raise
                logger.info("op=%s product_id=%r partition=%d offset=%d duplicate=%s",
                            op, product_id, msg.partition(), msg.offset(), duplicate)
        finally:
            consumer.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    delay = 1
    while True:
        try:
            consume()
        except (psycopg.OperationalError, KafkaException):
            logger.exception("CDC database or Kafka unavailable. Reconnecting in %ss", delay)
            sleep(delay)
            delay = min(30, delay * 2)


if __name__ == "__main__":
    main()
