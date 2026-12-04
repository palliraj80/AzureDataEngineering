import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from data_ingestion import load_csv
from scd_type_2 import apply_scd_type_2


class ScdType2Tests(unittest.TestCase):
    def setUp(self):
        self.initial = load_csv(os.path.join(PROJECT_ROOT, "sample_data", "customers_initial.csv"))
        self.updates = load_csv(os.path.join(PROJECT_ROOT, "sample_data", "customers_updates.csv"))
        self.late = load_csv(os.path.join(PROJECT_ROOT, "sample_data", "customers_late_arriving.csv"))

    def test_initial_load_has_one_current_row_per_customer(self):
        result = apply_scd_type_2([], self.initial, batch_id="initial")
        self.assertEqual(len(result), 4)
        self.assertEqual(sum(row["is_current"] for row in result), 4)

    def test_multiple_updates_create_three_versions_for_customer(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        result = apply_scd_type_2(initial, self.updates, batch_id="updates")
        customer_versions = [row for row in result if row["customer_id"] == "1001"]
        self.assertEqual(len(customer_versions), 3)
        self.assertEqual(sum(row["is_current"] for row in customer_versions), 1)
        self.assertEqual(customer_versions[0]["effective_end_date"], "2026-02-14")

    def test_duplicate_update_creates_only_one_new_customer_version(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        result = apply_scd_type_2(initial, self.updates, batch_id="updates")
        customer_versions = [row for row in result if row["customer_id"] == "1005"]
        self.assertEqual(len(customer_versions), 1)

    def test_deleted_customer_has_no_current_row(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        result = apply_scd_type_2(initial, self.updates, batch_id="updates")
        customer_versions = [row for row in result if row["customer_id"] == "1002"]
        self.assertTrue(customer_versions)
        self.assertFalse(any(row["is_current"] for row in customer_versions))

    def test_late_arriving_change_preserves_backdated_period(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        updated = apply_scd_type_2(initial, self.updates, batch_id="updates")
        result = apply_scd_type_2(updated, self.late, batch_id="late")
        customer_versions = [row for row in result if row["customer_id"] == "1001"]
        start_dates = [row["effective_start_date"] for row in customer_versions]
        self.assertIn("2026-01-25", start_dates)
        self.assertEqual(customer_versions[-1]["is_current"], True)

    def test_late_arriving_new_customer_is_current(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        result = apply_scd_type_2(initial, self.late, batch_id="late")
        customer_versions = [row for row in result if row["customer_id"] == "1006"]
        self.assertEqual(len(customer_versions), 1)
        self.assertTrue(customer_versions[0]["is_current"])

    def test_unchanged_backdated_record_does_not_create_version(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        unchanged = [dict(self.initial[0], effective_date="2026-01-05")]
        result = apply_scd_type_2(initial, unchanged, batch_id="late")
        customer_versions = [row for row in result if row["customer_id"] == "1001"]
        self.assertEqual(len(customer_versions), 1)


if __name__ == "__main__":
    unittest.main()
