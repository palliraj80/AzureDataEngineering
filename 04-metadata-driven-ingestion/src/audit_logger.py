"""Audit logging adapter with an in-memory implementation and SQL hook comments."""

from datetime import datetime
from typing import Dict, List


class AuditLogger:
    def __init__(self):
        self.entries: List[Dict] = []

    def start_batch(self, batch_id: str, start_time: datetime, table_count: int) -> None:
        self.entries.append({"event": "BATCH_STARTED", "batch_id": batch_id,
                             "start_time": start_time, "table_count": table_count})

    def log_source(self, source: Dict, batch_id: str, result: Dict) -> None:
        self.entries.append({"event": "SOURCE_EXECUTION", "batch_id": batch_id,
                             "source_id": source["source_id"],
                             "source_name": source["source_name"], **result})

    def end_batch(self, batch_id: str, end_time: datetime, status: str) -> None:
        self.entries.append({"event": "BATCH_COMPLETED", "batch_id": batch_id,
                             "end_time": end_time, "status": status})
