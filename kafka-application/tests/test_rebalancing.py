import os
import unittest
from unittest.mock import patch

from demo.rebalancing import Control
from demo.observer import sample, changes, ORDERS, PAYMENTS
from load_testing.flash_sale import order_prefix
from services.inventory.telemetry import Journal


class RebalancingTests(unittest.TestCase):
    def test_no_main_project(self):
        with patch.dict(os.environ, {"COMPOSE_PROJECT_NAME": "nt132-kafka"}, clear=True):
            with self.assertRaises(ValueError):
                Control()

    def test_input_scope(self):
        control = object.__new__(Control)
        for count in (-1, True, "2", 9):
            with self.assertRaises(ValueError):
                control.scale(count)
        with patch.object(control, "containers", return_value={}):
            with self.assertRaises(ValueError):
                control.action("stop", "inventory-1; whoami")
            with self.assertRaises(ValueError):
                control.action("exec", "inventory-1")

    def test_unknown(self):
        row = sample(None)
        for key in ("active_members", "partitions", "total_lag"):
            self.assertIsNone(row[key])
        self.assertEqual(row["group_state"], "UNKNOWN")

    def test_restore_stopped_replicas(self):
        control = object.__new__(Control)
        with patch.object(control, "containers", return_value={
                "inventory-1": {"container_status": "STOPPED"},
                "inventory-2": {"container_status": "RUNNING"}}), \
                patch.object(control, "request"), patch.object(control, "action") as action:
            control.scale(2)
            action.assert_called_once_with("start", "inventory-1")
            action.reset_mock()
            control.scale(0)
            action.assert_called_once_with("stop", "inventory-2")

    def test_no_member_is_not_an_assignment(self):
        from demo.observer import enrich
        data = dict(members=[], topics={})
        rows = [dict(client_id="a", name="inventory-1", container_status="STOPPED")]
        enrich(None, data, rows)
        self.assertEqual(rows[0]["member_status"], "ABSENT")
        self.assertIsNone(rows[0]["partitions"])
        data["members"] = [dict(client_id="a", member_id="old", assignment={ORDERS: [], PAYMENTS: [1]})]
        enrich(None, data, rows)
        self.assertEqual(rows[0]["connection"], "OFFLINE")
        self.assertEqual(rows[0]["member_status"], "ACTIVE")
        self.assertEqual(rows[0]["partitions"], [])
        self.assertEqual(rows[0]["assignment"][PAYMENTS], [1])

    def test_namespaces(self):
        self.assertEqual(order_prefix("FS-1"), "ORD-FS-1")
        self.assertEqual(order_prefix("RB-TEST-1"), "RB-TEST-1")

    def test_callback_isolation(self):
        journal = object.__new__(Journal)
        journal.owned = {}
        with patch.object(journal, "emit") as emit:
            from confluent_kafka import TopicPartition
            p = [TopicPartition(ORDERS, 1), TopicPartition(PAYMENTS, 1)]
            journal.callbacks()["on_assign"](None, p)
            journal.callbacks()["on_lost"](None, p[:1])
            self.assertEqual(journal.owned, {ORDERS: [], PAYMENTS: [1]})
            self.assertEqual(emit.call_args.args[0], "LOST")

    def test_compare_members(self):
        def group(mid):
            return dict(group_state="STABLE", members=[
                dict(member_id=mid, client_id=mid, assignment={ORDERS: [1], PAYMENTS: []})])
        self.assertEqual(list(changes(group("a"), group("a"), "s")), [])
        events = list(changes(group("a"), group("b"), "s"))
        self.assertEqual([e["event_type"] for e in events], ["LEFT", "JOINED", "TAKEOVER", "STABLE"])
        self.assertEqual(events[2]["topic"], ORDERS)
