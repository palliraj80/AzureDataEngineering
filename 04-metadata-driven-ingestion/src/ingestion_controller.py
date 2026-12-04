"""Coordinates metadata-driven full and incremental load routing."""

import uuid
from datetime import datetime, timezone
from typing import Dict, Iterable

from metadata_reader import get_active_sources
from full_load import execute_full_load
from incremental_load import execute_incremental_load
from audit_logger import AuditLogger


class IngestionController:
    def __init__(self, metadata_path: str, audit=None):
        self.metadata_path = metadata_path
        self.audit = audit or AuditLogger()

    def run(self, batch_group: int = None) -> Dict:
        """Execute all active sources in the requested batch group."""
        batch_id = str(uuid.uuid4())
        sources = get_active_sources(self.metadata_path, batch_group)
        results = []

        self.audit.start_batch(batch_id, datetime.now(timezone.utc), len(sources))
        for source in sources:
            try:
                if source["load_type"] == "incremental":
                    result = execute_incremental_load(source, batch_id)
                else:
                    result = execute_full_load(source, batch_id)
                results.append({"source_name": source["source_name"], "status": "SUCCESS", **result})
            except Exception as error:
                result = {"source_name": source["source_name"], "status": "FAILED", "error": str(error)}
                results.append(result)
                self.audit.log_source(source, batch_id, result)

        status = "FAILED" if any(result["status"] == "FAILED" for result in results) else "SUCCESS"
        self.audit.end_batch(batch_id, datetime.now(timezone.utc), status)
        return {"batch_id": batch_id, "status": status, "results": results}
