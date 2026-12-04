import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from change_detection import attribute_hash, deduplicate_source, get_change_type


class ChangeDetectionTests(unittest.TestCase):
    def setUp(self):
        self.record = {
            "customer_id": "1001", "customer_name": "Aisha Patel",
            "email": "aisha.patel@contoso.example", "city": "Austin",
            "state": "TX", "customer_segment": "Consumer",
        }

    def test_hash_changes_when_tracked_attribute_changes(self):
        old_hash = attribute_hash(self.record)
        changed = dict(self.record, city="Dallas")
        self.assertNotEqual(old_hash, attribute_hash(changed))

    def test_duplicate_source_keeps_latest_timestamp(self):
        first = dict(self.record, effective_date="2026-03-12", last_modified="2026-03-12T09:00:00Z")
        latest = dict(self.record, effective_date="2026-03-12", last_modified="2026-03-12T09:30:00Z")
        result = deduplicate_source([first, latest])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["last_modified"], "2026-03-12T09:30:00Z")

    def test_change_type_classifies_new_and_changed_records(self):
        self.assertEqual(get_change_type(None, self.record), "NEW")
        self.assertEqual(get_change_type(self.record, dict(self.record)), "UNCHANGED")
        self.assertEqual(get_change_type(self.record, dict(self.record, state="CA")), "ATTRIBUTE_CHANGE")


if __name__ == "__main__":
    unittest.main()
