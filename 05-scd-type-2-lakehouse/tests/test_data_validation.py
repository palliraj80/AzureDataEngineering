import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from data_validation import evaluate_customer_quality, validate_scd_dimension


class DataValidationTests(unittest.TestCase):
    def test_customer_quality_passes_clean_rows(self):
        rows = [{
            "customer_id": "1001",
            "customer_name": "Aisha Patel",
            "email": "aisha@contoso.example",
            "city": "Austin",
            "state": "TX",
            "customer_segment": "Consumer",
            "effective_date": "2026-01-10",
            "last_modified": "2026-01-10T08:00:00Z",
        }]
        result = evaluate_customer_quality(rows, {
            "required_columns": ["customer_id", "customer_name", "email", "city", "state", "customer_segment", "effective_date", "last_modified"],
            "unique_key": ["customer_id", "effective_date", "last_modified"],
            "allow_duplicate_source_rows": True,
            "email_regex": r"^[^@\s]+@[^@\s]+\.[^@\s]+$",
        })
        self.assertEqual(result["status"], "PASSED")

    def test_scd_dimension_validation_detects_overlap_and_duplicate(self):
        rows = [
            {"customer_id": "1001", "effective_start_date": "2026-01-10", "effective_end_date": "2026-02-15", "is_current": False, "is_deleted": False, "attribute_hash": "aaa"},
            {"customer_id": "1001", "effective_start_date": "2026-02-01", "effective_end_date": "9999-12-31", "is_current": True, "is_deleted": False, "attribute_hash": "bbb"},
            {"customer_id": "1001", "effective_start_date": "2026-02-01", "effective_end_date": "9999-12-31", "is_current": True, "is_deleted": False, "attribute_hash": "bbb"},
        ]
        result = validate_scd_dimension(rows)
        self.assertEqual(result["status"], "FAILED")
        self.assertGreater(result["overlaps"], 0)
        self.assertGreater(result["duplicate_versions"], 0)


if __name__ == "__main__":
    unittest.main()
