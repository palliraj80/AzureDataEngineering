import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from full_load import build_full_load_query, execute_full_load
from incremental_load import build_incremental_query, execute_incremental_load
from watermark_manager import WatermarkManager


class LoadFrameworkTests(unittest.TestCase):
    def setUp(self):
        self.source = {
            "source_id": 1, "source_name": "erp_orders",
            "database_name": "ERP", "schema_name": "Sales", "table_name": "Orders",
            "load_type": "incremental", "watermark_column": "ModifiedAt",
            "target_table": "fact_orders", "business_key": ["OrderId"],
        }

    def test_full_load_query_is_qualified(self):
        source = dict(self.source, load_type="full")
        query = build_full_load_query(source)
        self.assertIn("[ERP].[Sales].[Orders]", query)

    def test_incremental_query_has_lower_and_upper_bounds(self):
        query = build_incremental_query(self.source, "2026-01-01", "2026-01-31")
        self.assertIn("[ModifiedAt] >", query)
        self.assertIn("[ModifiedAt] <=", query)

    def test_watermark_commits_after_successful_incremental_load(self):
        manager = WatermarkManager()
        result = execute_incremental_load(
            self.source, "batch-1", manager=manager,
            rows=[{"OrderId": 1, "ModifiedAt": "2026-01-31"}],
            high_watermark="2026-01-31",
        )
        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(manager.get_watermark(1), "2026-01-31")


if __name__ == "__main__":
    unittest.main()
