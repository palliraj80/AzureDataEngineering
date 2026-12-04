import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from data_quality import evaluate_rules, schema_validation


class DataQualityTests(unittest.TestCase):
    def test_rejects_null_and_duplicate_rows(self):
        rows = [
            {"OrderId": 1, "CustomerId": 10, "OrderDate": "2026-01-01", "TotalAmount": 25, "ModifiedAt": "2026-01-01"},
            {"OrderId": 1, "CustomerId": None, "OrderDate": "2026-01-02", "TotalAmount": 30, "ModifiedAt": "2026-01-02"},
        ]
        rules = {
            "null_checks": ["CustomerId"],
            "duplicate_keys": ["OrderId"],
            "required_columns": ["OrderId", "CustomerId"],
            "fail_on_error": True,
        }
        result = evaluate_rules(rows, rules)
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["duplicate_failures"], 1)

    def test_accepts_complete_unique_rows(self):
        rows = [{"OrderId": 1, "CustomerId": 10}, {"OrderId": 2, "CustomerId": 11}]
        result = evaluate_rules(rows, {"null_checks": ["OrderId"], "required_columns": ["OrderId", "CustomerId"], "fail_on_error": True})
        self.assertEqual(result["status"], "PASSED")

    def test_schema_validation_reports_missing_columns(self):
        missing = schema_validation([{"OrderId": 1}], ["OrderId", "CustomerId"])
        self.assertEqual(missing, ["CustomerId"])


if __name__ == "__main__":
    unittest.main()
