import os
import sys
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src"))

from metadata_reader import get_active_sources


class MetadataReaderTests(unittest.TestCase):
    def test_loads_incremental_and_full_sources(self):
        path = os.path.join(PROJECT_ROOT, "config", "source_metadata.json")
        sources = get_active_sources(path)
        self.assertGreaterEqual(len(sources), 3)
        self.assertIn("incremental", {source["load_type"] for source in sources})

    def test_filters_by_batch_group(self):
        path = os.path.join(PROJECT_ROOT, "config", "source_metadata.json")
        sources = get_active_sources(path, batch_group=1)
        self.assertTrue(all(source["batch_group"] == 1 for source in sources))


if __name__ == "__main__":
    unittest.main()
