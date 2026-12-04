import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from watermark_manager import WatermarkManager


class WatermarkManagerTests(unittest.TestCase):
    def test_default_watermark_is_oldest(self):
        manager = WatermarkManager()
        self.assertEqual(manager.get_watermark(99), "1900-01-01T00:00:00Z")

    def test_successful_advance_is_committed(self):
        manager = WatermarkManager({1: "2026-01-01T00:00:00Z"})
        manager.advance_watermark(1, "2026-01-02T00:00:00Z", "batch-1")
        self.assertEqual(manager.get_watermark(1), "2026-01-02T00:00:00Z")


if __name__ == "__main__":
    unittest.main()
