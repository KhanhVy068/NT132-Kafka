"""Run from kafka-application/: python -m unittest discover -s tests -p 'test_cdc_adapter.py' -v
Copy into kafka-application/tests/test_cdc_adapter.py.
"""
import json
import unittest
from unittest.mock import Mock, patch

from services.inventory import cdc_adapter as adapter


def cdc(table, op, after, before=None):
    return {
        "source": {"schema": "public", "table": table, "ts_ms": 1797600000000},
        "op": op, "after": after, "before": before,
    }


class AdapterUnitTests(unittest.TestCase):
    def test_stock_updated_and_stable_id(self):
        row = {"product_id": "P01", "stock": 98, "version": 1}
        topic, key, event = adapter.convert_change(
            adapter.PRODUCTS_TOPIC, cdc("products", "u", row, {"version": 0})
        )
        self.assertEqual((topic, key), ("inventory.updated", "P01"))
        self.assertEqual(event["data"], {"product_id": "P01", "stock_after": 98, "version": 1})
        same = adapter.convert_change(adapter.PRODUCTS_TOPIC, cdc("products", "u", row, {"version": 0}))[2]
        self.assertEqual(event["event_id"], same["event_id"])

    def test_seed_product_snapshot(self):
        topic, key, event = adapter.convert_change(adapter.PRODUCTS_TOPIC, cdc(
            "products", "r", {"product_id": "P01", "stock": 100, "version": 0}
        ))
        self.assertEqual(event["event_type"], "StockUpdated")
        self.assertEqual(event["data"]["stock_after"], 100)

    def test_reservation_success_and_rejection(self):
        for status, success in (("RESERVED", True), ("REJECTED", False)):
            row = {"order_id": "O001", "product_id": "P01", "quantity": 2, "status": status}
            topic, key, event = adapter.convert_change(adapter.RESERVATIONS_TOPIC, cdc("reservations", "c", row))
            self.assertEqual((topic, key), ("inventory.results", "O001"))
            self.assertIs(event["data"]["success"], success)

    def test_snapshot_reservation_and_release_not_payment(self):
        for op in ("r", "u"):
            row = {"order_id": "O001", "product_id": "P01", "quantity": 2, "status": "RELEASED"}
            self.assertIsNone(adapter.convert_change(adapter.RESERVATIONS_TOPIC, cdc("reservations", op, row)))

    def test_commit_only_after_confirmed_delivery(self):
        row = {"product_id": "P01", "stock": 98, "version": 1}
        message = Mock()
        message.error.return_value = None
        message.topic.return_value = adapter.PRODUCTS_TOPIC
        message.value.return_value = json.dumps(cdc("products", "u", row, {"version": 0})).encode()
        calls = []
        with patch.object(adapter, "publish_confirmed", side_effect=lambda *_: calls.append("ack")), \
             patch.object(adapter, "commit_message", side_effect=lambda *_: calls.append("commit")):
            adapter.process_message(Mock(), Mock(), message)
            self.assertEqual(calls, ["ack", "commit"])
        with patch.object(adapter, "publish_confirmed", side_effect=RuntimeError("Kafka down")), \
             patch.object(adapter, "commit_message") as commit:
            with self.assertRaises(RuntimeError):
                adapter.process_message(Mock(), Mock(), message)
            commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
