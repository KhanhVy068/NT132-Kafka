import os
import unittest
from unittest.mock import MagicMock

from scripts.seed_demo_products import PRODUCTS, seed
from services.inventory import cdc_adapter, database, product_service as service


class ProductTests(unittest.TestCase):
    def test_input_validation_before_sql(self):
        db = MagicMock()
        for pid, stock, name in [("", 0, None), ("X"*51, 1, None), ("A", -1, "a"),
                                 ("A", True, "a"), ("A", 2**31, "a"), ("A", 1, " "),
                                 ("A", 1, "x"*256)]:
            with self.subTest(pid=pid, stock=stock, name=name), self.assertRaises(ValueError):
                service.create_product(db, pid, stock, product_name=name)
        with self.assertRaises(ValueError):
            service.update_stock(db, "A", -1, expected_version=0)
        db.execute.assert_not_called()

    def test_duplicate_seed_keeps_legacy_result(self):
        db = MagicMock()
        db.execute.return_value.fetchone.side_effect = [{"product_id": "A"}, None]
        self.assertTrue(database.seed_product(db, "A", 10))
        self.assertFalse(database.seed_product(db, "A", 100))

    def test_stale_version_and_no_op(self):
        db = MagicMock()
        db.execute.return_value.fetchone.return_value = {"version": 4, "stock": 8}
        with self.assertRaises(service.ProductConflict):
            service.update_stock(db, "A", 20, expected_version=3)
        self.assertEqual(service.update_stock(db, "A", 8, expected_version=4)["version"], 4)
        self.assertEqual(db.execute.call_count, 2)

    def test_metadata_does_not_publish_stock(self):
        row = dict(product_id="A", version=2, stock=8, product_name="A", is_active=True)
        change = dict(source={"schema": "public", "table": "products"}, op="u", before=row,
                      after=dict(row, product_name="B", image_url="/a.png", is_active=False))
        self.assertIsNone(cdc_adapter.convert_change(cdc_adapter.PRODUCTS_TOPIC, change))
        change["after"].update(version=3, stock=9)
        event = cdc_adapter.convert_change(cdc_adapter.PRODUCTS_TOPIC, change)[2]
        self.assertEqual(event["data"], dict(product_id="A", stock_after=9, version=3))


@unittest.skipUnless(os.getenv("PRODUCT_TEMP_TEST") == "1", "Opt-in temporary PostgreSQL tables")
class TemporaryProducts(unittest.TestCase):
    def setUp(self):
        self.db = database.get_connection()
        self.addCleanup(self.db.close)
        # No public tables in the search path. All DDL and data are session-local.
        self.db.execute("SET search_path TO pg_temp")
        self.db.execute("CREATE TEMP TABLE test_namespace (id int)")
        self.assertIsNone(self.db.execute("SELECT to_regclass('products') AS t").fetchone()["t"])

    def test_existing_schema_and_repeatable_seed(self):
        db = self.db
        db.execute("""CREATE TEMP TABLE products(product_id varchar(50) PRIMARY KEY,
                    stock integer NOT NULL, version bigint NOT NULL DEFAULT 0)""")
        db.execute("INSERT INTO products VALUES ('P01', 7, 5)")
        database.init_db(db)
        database.init_db(db)
        self.assertEqual(sum(created for _, _, created in seed(db)), 9)
        self.assertFalse(any(created for _, _, created in seed(db)))
        self.assertEqual(len(service.list_products(db)), len(PRODUCTS))
        row = service.get_product(db, "P01")
        self.assertEqual((row["product_name"], row["stock"], row["version"]), ("P01", 7, 5))
        self.assertTrue(row["is_active"])
        self.assertEqual(service.search_products(db, "phím")[0]["product_id"], "P02")

    def test_edits_and_release_after_deactivation(self):
        db = self.db
        database.init_db(db)
        a = service.create_product(db, "T", 10)
        self.assertIsNone(service.create_product(db, "T", 500))
        b = service.update_product(db, "T", product_name="Tai nghe", expected_updated_at=a["updated_at"])
        self.assertEqual(b["product_name"], "Tai nghe")
        self.assertGreater(b["updated_at"], a["updated_at"])
        with self.assertRaises(service.ProductConflict):
            service.update_product(db, "T", product_name="old", expected_updated_at=a["updated_at"])
        c = service.update_product(db, "T", image_url="/t.png", expected_updated_at=b["updated_at"])
        self.assertEqual((c["image_url"], c["stock"], c["version"]), ("/t.png", 10, 0))
        d = service.update_stock(db, "T", 15, expected_version=0)
        self.assertEqual((d["stock"], d["version"]), (15, 1))
        self.assertTrue(database.reserve_stock(db, "old", "T", 2)["success"])
        with self.assertRaises(service.ProductConflict):
            service.update_stock(db, "T", 50, expected_version=1)
        off = service.deactivate_product(db, "T")
        self.assertFalse(off["is_active"])
        self.assertEqual(service.list_products(db, active_only=True), [])
        self.assertEqual(database.reserve_stock(db, "new", "T", 1)["status"], "REJECTED")
        self.assertEqual(database.release_stock(db, "old")["stock_after"], 15)
        self.assertEqual(database.get_reservation(db, "old")["status"], "RELEASED")
        on = service.reactivate_product(db, "T")
        self.assertTrue(on["is_active"])
        self.assertEqual(on["version"], 3)
        self.assertTrue(database.reserve_stock(db, "next", "T", 1)["success"])
