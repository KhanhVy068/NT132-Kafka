import unittest
from unittest.mock import Mock

from load_testing.flash_sale_controller import validate
from load_testing.flash_sale_metrics import (
    Delivery, get_partition_lag, partition_stats, pending, settled, payments_applied,
)


class ControllerTests(unittest.TestCase):
    def test_inputs(self):
        validate("FS-TEST", 10000, 1, 500, "FS-001")
        validate("FS-TEST", 1, 1, 0, "a")
        for args in [(0, 1, 1, "a"), (1, -1, 1, "a"), (1, 1, float("nan"), "a"),
                     (1, 1, -1, "a"), (1, 1, True, "a"), (1, 1, 1, "a%")]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                validate("FS-TEST", *args)

    def test_delivery_is_not_submission(self):
        delivery = Delivery()
        for _ in range(3):
            delivery.record("submitted", None)
        delivery.record("immediate_failures", None)
        delivery.record("delivery_failures", None)
        msg = Mock()
        msg.partition.return_value = 3
        delivery.record("acknowledged", msg)
        counts, sent = delivery.read()
        self.assertEqual(counts, dict(attempted=4, sent=1, unconfirmed=1, send_failed=2, flushing=False))
        self.assertEqual(sent, {3: 1})
        self.assertIsNone(pending(1, 0, 1))
        self.assertIsNone(pending(1, 2, 0))
        self.assertEqual(pending(12, 8, 0), 4)

    def test_partitions_uncommitted_or_outside_retention(self):
        for committed in (-1001, 3, 11, None):
            result = partition_stats({0: (4, 10), 1: (0, 9)}, {0: committed, 1: 7},
                                     {}, {0: 4}, "EMPTY")
            self.assertIsNone(result["consumer_lag"])
            self.assertIsNone(result["partitions"][0]["consumer_id"])
            self.assertEqual(result["partitions"][1]["lag"], 2)

    def test_lag_independent_of_run(self):
        row = partition_stats({2: (0, 500), 4: (0, 110)}, {2: 400, 4: 80}, {2: "member"},
                              {2: 5, 4: 7}, "STABLE")
        self.assertEqual(row["consumer_lag"], 130)
        self.assertEqual(sum(p["sent"] for p in row["partitions"]), 12)
        self.assertEqual(row["partitions"][0]["consumer_id"], "member")

    def test_metadata_failure(self):
        admin = Mock()
        admin.list_topics.side_effect = TimeoutError()
        result = get_partition_lag({2: 12}, admin)
        self.assertIsNone(result["consumer_lag"])
        self.assertEqual(result["group_state"], "UNKNOWN")
        self.assertEqual(result["partitions"][0]["sent"], 12)

    def test_release_and_inventory_payment_barrier(self):
        row = dict(processed=3, synced=True, reserved=1, released=1, payment_success=1,
                   payment_failure=1, ever_reserved=2, notifications=2)
        self.assertTrue(settled(row, 3))
        self.assertFalse(settled(dict(row, released=0), 3))
        inv, pay = Mock(), Mock()
        pay.execute.return_value = [{"event_id": "a"}, {"event_id": "b"}]
        inv.execute.return_value.fetchone.side_effect = [{"n": 1}, {"n": 2}]
        self.assertFalse(payments_applied((inv, pay, None, None), "a", "FS-TEST"))
        self.assertTrue(payments_applied((inv, pay, None, None), "a", "FS-TEST"))
