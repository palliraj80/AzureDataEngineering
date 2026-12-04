"""Audit logging for execution-level and table-level ingestion events.

The in-memory implementation is used by tests and local runs. Replace the
``persist_*`` methods in a production adapter with parameterized SQL or an
observability sink such as Azure Monitor.
"""

from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional


class AuditLogger:
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.entries: List[Dict] = []

    def start_batch(self, batch_id: str, start_time: datetime, table_count: int) -> None:
        self.entries.append({"event": "BATCH_STARTED", "batch_id": batch_id,
                             "environment": self.environment, "start_time": start_time,
                             "table_count": table_count, "status": "RUNNING"})

    def log_source(self, source: Dict, batch_id: str, result: Dict) -> None:
        now = datetime.now(timezone.utc)
        entry = {
            "event": "SOURCE_EXECUTION", "batch_id": batch_id,
            "source_id": source["source_id"], "source_name": source["source_name"],
            "load_type": source["load_type"], "recorded_at": now,
        }
        entry.update(result)
        self.entries.append(entry)

    def end_batch(self, batch_id: str, end_time: datetime, status: str,
                  error_message: Optional[str] = None) -> None:
        self.entries.append({"event": "BATCH_COMPLETED", "batch_id": batch_id,
                             "end_time": end_time, "status": status,
                             "error_message": error_message})

    def get_entries(self) -> Iterable[Dict]:
        """Return a copy to prevent callers from mutating audit state."""
        return [dict(entry) for entry in self.entries]

    def get_batch_entries(self, batch_id: str) -> List[Dict]:
        return [entry for entry in self.entries if entry.get("batch_id") == batch_id]
