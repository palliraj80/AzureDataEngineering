"""Watermark state manager with committed and pending watermark behavior."""

from copy import deepcopy
from datetime import datetime, timezone
from typing import Dict, Optional


class WatermarkManager:
    def __init__(self, initial: Dict[int, str] = None):
        self.watermarks = deepcopy(initial or {})
        self.pending: Dict[int, str] = {}
        self.history: Dict[int, list] = {}

    def get_watermark(self, source_id: int) -> str:
        """Return the last committed watermark for a source."""
        return self.watermarks.get(source_id, "1900-01-01T00:00:00Z")

    def stage_watermark(self, source_id: int, high_watermark: str) -> None:
        """Stage a candidate watermark; staging never changes restart state."""
        if not high_watermark or str(high_watermark).strip() == "":
            raise ValueError("High watermark cannot be empty")
        self.pending[source_id] = str(high_watermark)

    def get_pending_watermark(self, source_id: int) -> Optional[str]:
        return self.pending.get(source_id)

    def advance_watermark(self, source_id: int, high_watermark: str, batch_id: str) -> None:
        """Commit a watermark only after the merge and validation succeed."""
        if not high_watermark:
            raise ValueError("High watermark cannot be empty")
        previous = self.get_watermark(source_id)
        if str(high_watermark) < previous:
            raise ValueError("Cannot move watermark backward")

        self.watermarks[source_id] = str(high_watermark)
        self.pending.pop(source_id, None)
        self.history.setdefault(source_id, []).append({
            "batch_id": batch_id,
            "previous": previous,
            "committed": str(high_watermark),
            "committed_at": datetime.now(timezone.utc).isoformat(),
        })

    def rollback_pending(self, source_id: int) -> Optional[str]:
        """Discard an uncommitted high-water value after a failed execution."""
        return self.pending.pop(source_id, None)

    def snapshot(self) -> Dict:
        """Return serializable state for a restart or audit export."""
        return {"committed": deepcopy(self.watermarks), "pending": deepcopy(self.pending)}
