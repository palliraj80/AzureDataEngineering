"""Incremental-load execution contract with watermark-based extraction."""

from typing import Dict, Optional
from audit_logger import AuditLogger
from watermark_manager import WatermarkManager


def build_incremental_query(source: Dict, last_watermark: str) -> str:
    watermark = source["watermark_column"]
    return (
        f"SELECT * FROM {source['database_name']}.{source['schema_name']}.{source['table_name']} "
        f"WHERE {watermark} > '{last_watermark}' ORDER BY {watermark}"
    )


def execute_incremental_load(source: Dict, batch_id: str, manager: Optional[WatermarkManager] = None,
                            audit=None) -> Dict:
    """Read, stage, validate, merge, and advance a watermark for one source."""
    manager = manager or WatermarkManager()
    audit = audit or AuditLogger()
    last = manager.get_watermark(source["source_id"])

    query = build_incremental_query(source, last)
    # Databricks obtains the high watermark in the same source snapshot,
    # performs MERGE by business_key, and calls advance only after success.
    audit.log_source(source, batch_id, {"status": "RUNNING", "rows_read": 0, "rows_written": 0})
    return {
        "load_type": "incremental",
        "last_watermark": last,
        "query": query,
        "bronze_path": f"/bronze/{source['source_name']}/{batch_id}",
        "silver_path": f"/silver/{source['target_table']}",
    }
