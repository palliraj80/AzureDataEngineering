"""In-memory and exportable audit logging for SCD Type 2 batches."""

from datetime import datetime, timezone
from typing import Dict, Iterable, List


class AuditLogger:
    def __init__(self, batch_id: str):
        self.batch_id = batch_id
        self.entries: List[Dict] = []

    def add(self, event: str, status: str, details: Dict = None) -> None:
        entry = {
            "batch_id": self.batch_id,
            "event": event,
            "status": status,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        }
        if details:
            entry.update(details)
        self.entries.append(entry)

    def start(self, source_rows: int) -> None:
        self.add("BATCH_STARTED", "RUNNING", {"source_rows": source_rows})

    def record_change(self, customer_id, change_type: str, effective_date: str) -> None:
        self.add("CUSTOMER_CHANGE", "SUCCESS", {
            "customer_id": customer_id,
            "change_type": change_type,
            "effective_date": effective_date,
        })

    def record_quality(self, status: str, failures: Dict) -> None:
        self.add("DATA_QUALITY", status, {"failures": failures})

    def complete(self, status: str, output_rows: int = None) -> None:
        details = {} if output_rows is None else {"output_rows": output_rows}
        self.add("BATCH_COMPLETED", status, details)

    def get_entries(self) -> Iterable[Dict]:
        return [dict(entry) for entry in self.entries]
