import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from ingestion_controller import IngestionController


class IngestionControllerTests(unittest.TestCase):
    def setUp(self):
        self.metadata = os.path.join(PROJECT_ROOT, "config", "source_metadata.json")

    def test_runs_requested_batch(self):
        controller = IngestionController(self.metadata)
        result = controller.run(batch_group=1)
        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(len(result["results"]), 2)

    def test_source_selection_is_restartable(self):
        controller = IngestionController(self.metadata)
        result = controller.run(source_ids=[3])
        self.assertEqual(len(result["results"]), 1)
        self.assertEqual(result["results"][0]["source_name"], "crm_customers")

    def test_batch_plan_supports_many_tables(self):
        controller = IngestionController(self.metadata)
        plan = controller.run_all_batches()
        self.assertGreaterEqual(len(plan), 4)
        self.assertEqual(sum(len(names) for names in plan.values()), 12)


if __name__ == "__main__":
    unittest.main()
