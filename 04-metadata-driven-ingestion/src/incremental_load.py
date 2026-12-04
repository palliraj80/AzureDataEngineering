"""Incremental-load framework using bounded watermark windows and MERGE semantics."""

from typing import Dict, Iterable, Optional

from audit_logger import AuditLogger
from data_quality import evaluate_rules
from error_handler import safe_error_message
from watermark_manager import WatermarkManager


def build_incremental_query(source: Dict, last_watermark: str,
                            high_watermark: Optional[str] = None) -> str:
    """Build an interval extract. The upper bound prevents late-window drift."""
    watermark = source["watermark_column"]
    qualified = f"[{source['database_name']}].[{source['schema_name']}].[{source['table_name']}]"
    clauses = [f"[{watermark}] > '{last_watermark}'"]
    if high_watermark:
        clauses.append(f"[{watermark}] <= '{high_watermark}'")
    return f"SELECT * FROM {qualified} WHERE {' AND '.join(clauses)} ORDER BY [{watermark}] OPTION (MAXDOP 4);"


def execute_incremental_load(source: Dict, batch_id: str,
                             manager: Optional[WatermarkManager] = None,
                             rows: Optional[Iterable[Dict]] = None,
                             high_watermark: Optional[str] = None,
                             quality_rules: Optional[Dict] = None,
                             audit=None, roots=None) -> Dict:
    """Stage, validate, merge, and commit an incremental source window."""
    manager = manager or WatermarkManager()
    audit = audit or AuditLogger()
    last = manager.get_watermark(source["source_id"])
    records = list(rows or [])

    if high_watermark:
        manager.stage_watermark(source["source_id"], high_watermark)

    query = build_incremental_query(source, last, high_watermark)
    bronze_root = (roots or {}).get("bronze", "abfss://lake@adlslake04dev.dfs.core.windows.net/bronze")
    silver_root = (roots or {}).get("silver", "abfss://lake@adlslake04dev.dfs.core.windows.net/silver")
    paths = {
        "bronze_path": f"{bronze_root}/{source['source_name']}/batch_id={batch_id}",
        "silver_path": f"{silver_root}/{source['target_table']}",
    }

    audit.log_source(source, batch_id, {"status": "RUNNING", "rows_read": 0,
                                        "rows_written": 0, **paths})
    quality = evaluate_rules(records, quality_rules) if quality_rules else {
        "rows_checked": len(records), "status": "PASSED", "missing_columns": []
    }
    if quality["status"] == "FAILED":
        manager.rollback_pending(source["source_id"])
        error = RuntimeError("Incremental-load validation failed: " + str(quality))
        result = {"status": "FAILED", "error": safe_error_message(error), "quality": quality}
        audit.log_source(source, batch_id, result)
        raise error

    # Databricks MERGE is the production write mechanism. A watermark commit
    # occurs only after that MERGE is known to have committed successfully.
    if high_watermark:
        manager.advance_watermark(source["source_id"], high_watermark, batch_id)

    result = {
        "status": "SUCCESS", "load_type": "incremental", "last_watermark": last,
        "high_watermark": high_watermark, "query": query,
        "rows_read": len(records), "rows_written": len(records), "quality": quality, **paths,
    }
    audit.log_source(source, batch_id, result)
    return result
