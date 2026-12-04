"""Coordinates metadata-driven, restartable full and incremental executions."""

import uuid
from datetime import datetime, timezone
from typing import Dict, Iterable, Optional

from audit_logger import AuditLogger
from error_handler import classify_error, retry_decision, safe_error_message
from full_load import execute_full_load
from incremental_load import execute_incremental_load
from metadata_reader import get_active_sources, split_by_batch
from watermark_manager import WatermarkManager


class IngestionController:
    def __init__(self, metadata_path: str, audit=None,
                 watermark_manager: Optional[WatermarkManager] = None,
                 environment: str = "dev", quality_rules_path: Optional[str] = None,
                 roots: Optional[Dict] = None):
        self.metadata_path = metadata_path
        self.audit = audit or AuditLogger(environment)
        self.watermarks = watermark_manager or WatermarkManager()
        self.environment = environment
        self.quality_rules_path = quality_rules_path
        self.roots = roots

    def run(self, batch_group: Optional[int] = None,
            source_ids: Optional[Iterable[int]] = None) -> Dict:
        """Execute active sources independently so one failure does not block others."""
        batch_id = str(uuid.uuid4())
        sources = get_active_sources(self.metadata_path, batch_group, self.environment)
        if source_ids:
            selected = set(source_ids)
            sources = [source for source in sources if source["source_id"] in selected]

        start = datetime.now(timezone.utc)
        self.audit.start_batch(batch_id, start, len(sources))
        results = []

        for source in sources:
            result = self._run_source(source, batch_id)
            results.append({"source_name": source["source_name"], **result})

        status = "FAILED" if any(result["status"] == "FAILED" for result in results) else "SUCCESS"
        end = datetime.now(timezone.utc)
        errors = [result.get("error") for result in results if result["status"] == "FAILED"]
        self.audit.end_batch(batch_id, end, status, "; ".join(errors) if errors else None)
        return {"batch_id": batch_id, "status": status, "started_at": start.isoformat(),
                "completed_at": end.isoformat(), "results": results}

    def run_all_batches(self) -> Dict:
        """Return a batch-plan summary for scheduled 400+ table deployments."""
        sources = get_active_sources(self.metadata_path, environment=self.environment)
        return {batch: [source["source_name"] for source in sources]
                for batch, sources in split_by_batch(sources).items()}

    def _run_source(self, source: Dict, batch_id: str) -> Dict:
        retry_count = 0
        max_retries = int(source.get("retry_count", 3))

        while True:
            try:
                if source["load_type"] == "incremental":
                    result = execute_incremental_load(
                        source, batch_id, manager=self.watermarks, audit=self.audit, roots=self.roots)
                else:
                    result = execute_full_load(source, batch_id, audit=self.audit, roots=self.roots)
                return {"status": "SUCCESS", "retry_count": retry_count, **result}
            except Exception as error:
                decision = retry_decision(error, retry_count, max_retries)
                if not decision["should_retry"]:
                    result = {"status": "FAILED", "classification": classify_error(error),
                              "retry_count": retry_count,
                              "error": safe_error_message(error, 4000)}
                    self.audit.log_source(source, batch_id, result)
                    return result
                retry_count = decision["retry_count"]
