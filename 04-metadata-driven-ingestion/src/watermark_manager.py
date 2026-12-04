"""In-memory watermark manager for local use and testing."""

from copy import deepcopy
from typing import Dict


class WatermarkManager:
    def __init__(self, initial: Dict[int, str] = None):
        self.watermarks = deepcopy(initial or {})

    def get_watermark(self, source_id: int) -> str:
        return self.watermarks.get(source_id, "1900-01-01T00:00:00Z")

    def advance_watermark(self, source_id: int, high_watermark: str, batch_id: str) -> None:
        """Commit a watermark only after the caller confirms a successful merge."""
        if not high_watermark:
            raise ValueError("High watermark cannot be empty")
        self.watermarks[source_id] = high_watermark
