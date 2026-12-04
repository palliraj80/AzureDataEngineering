import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from data_ingestion import load_csv
from scd_type_2 import apply_scd_type_2


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.initial = load_csv(os.path.join(PROJECT_ROOT, "sample_data", "customers_initial.csv"))
        self.updates = load_csv(os.path.join(PROJECT_ROOT, "sample_data", "customers_updates.csv"))

    def test_same_initial_batch_returns_same_rows(self):
        first = apply_scd_type_2([], self.initial, batch_id="initial")
        second = apply_scd_type_2([], self.initial, batch_id="initial")
        self.assertEqual(first, second)

    def test_update_rerun_does_not_duplicate_versions(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        first = apply_scd_type_2(initial, self.updates, batch_id="updates")
        second = apply_scd_type_2(first, self.updates, batch_id="updates")
        self.assertEqual(len(first), len(second))

        for customer_id in {row["customer_id"] for row in first}:
            keys = [(row["effective_start_date"], row["attribute_hash"])
                    for row in first if row["customer_id"] == customer_id]
            rerun_keys = [(row["effective_start_date"], row["attribute_hash"])
                          for row in second if row["customer_id"] == customer_id]
            self.assertEqual(keys, rerun_keys)

    def test_surrogate_keys_are_deterministic(self):
        initial = apply_scd_type_2([], self.initial, batch_id="initial")
        rerun = apply_scd_type_2([], self.initial, batch_id="initial-rerun")
        first_keys = sorted(row["customer_key"] for row in initial)
        rerun_keys = sorted(row["customer_key"] for row in rerun)
        self.assertEqual(first_keys, rerun_keys)


if __name__ == "__main__":
    unittest.main()
