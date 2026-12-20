"""Inventory telemetry. No DB calls or offset/assignment changes in callbacks."""
from datetime import datetime, timezone
import json
import logging
from queue import Queue, Full
from socket import gethostname
from threading import Thread
from uuid import uuid4

from psycopg.types.json import Jsonb

from config.kafka_config import GROUP_INVENTORY
from services.inventory.database import get_connection


def now():
    return datetime.now(timezone.utc).isoformat()


def event(session, source, kind, description, consumer=None, client=None,
          topic=None, parts=None, before=None, after=None):
    return dict(timestamp=now(), session_id=session, group_id=GROUP_INVENTORY,
                consumer_id=consumer, client_id=client, source=source, event_type=kind,
                description=description, topic=topic, partitions=parts,
                previous_assignment=before, current_assignment=after)


def save(db, row):
    db.execute("INSERT INTO rebalance_events(observed_at,payload) VALUES (%s,%s)",
               (row["timestamp"], Jsonb(row)))


class Journal:
    def __init__(self):
        self.client = "inventory-" + gethostname()
        self.session = uuid4().hex
        self.owned = {}
        self.connected = None
        self.queue = Queue(2048)
        self.dropped = 0
        self.thread = Thread(target=self.write, daemon=True)
        self.thread.start()
        self.emit("STARTED", "Inventory process started")

    def write(self):
        db = None
        try:
            while (row := self.queue.get()) is not None:
                try:
                    if db is None:
                        db = get_connection()
                    save(db, row)
                except Exception as exc:
                    logging.warning("Telemetry unavailable: %s", type(exc).__name__)
                    if db:
                        db.close()
                    db = None
        finally:
            if db:
                db.close()

    def emit(self, kind, detail, source="process", **fields):
        try:
            self.queue.put_nowait(event(self.session, source, kind, detail,
                                        self.client, self.client, **fields))
        except Full:
            self.dropped += 1

    def stats(self, raw):
        up = any(b["state"] == "UP" for b in json.loads(raw)["brokers"].values())
        if up != self.connected:
            self.connected = up
            self.emit("CONNECTED" if up else "NO_BROKER", "Broker connection sample", "stats")

    def config(self):
        return {"client.id": self.client, "statistics.interval.ms": 1000, "stats_cb": self.stats,
                "error_cb": lambda err: self.emit("ERROR", err.name(), "callback")}

    def change(self, kind, partitions):
        topics = {p.topic for p in partitions}
        for topic in topics:
            parts = sorted(p.partition for p in partitions if p.topic == topic)
            old = set(self.owned.get(topic, []))
            new = old.union(parts) if kind == "ASSIGNED" else old.difference(parts)
            self.owned[topic] = sorted(new)
            self.emit(kind, f"{kind} {topic} {parts}", "callback", topic=topic,
                      parts=parts, before=sorted(old), after=sorted(new))

    def callbacks(self):
        return {"on_assign": lambda c, p: self.change("ASSIGNED", p),
                "on_revoke": lambda c, p: self.change("REVOKED", p),
                "on_lost": lambda c, p: self.change("LOST", p)}

    def close(self):
        self.emit("STOPPED", f"Process exiting, dropped telemetry: {self.dropped}")
        try:
            self.queue.put(None, timeout=1)
        except Full:
            logging.warning("Inventory journal full")
        self.thread.join(timeout=3)
