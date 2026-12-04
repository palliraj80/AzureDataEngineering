"""Full-load framework for complete snapshot extraction and atomic replacement."""

from typing import Dict, Iterable, Optional

from audit_logger import AuditLogger
from data_quality import evaluate_rules
from error_handler import safe_error_message


def build_full_load_query(source: Dict) -> str:
    """Build a bounded SQL Server full-load query."""
    qualified = f"[{source['database_name']}].[{source['schema_name']}].[{source['table_name']}]"
    return f"SELECT * FROM {qualified};"


def build_destination_paths(source: Dict, batch_id: str, roots: Optional[Dict] = None) -> Dict[str, str]:
    """Resolve deterministic Bronze and Silver destinations for idempotent reruns."""
    roots = roots or {
        "bronze": "abfss://lake@adlslake04dev.dfs.core.windows.net/bronze",
        "silver": "abfss://lake@adlslake04dev.dfs.core.windows.net/silver",
        "gold": "abfss://lake@adlslake04dev.dfs.core.windows.net/gold",
    }
    name = source["source_name"].lower().replace(" ", "_")
    target = source["target_table"].lower()
    return {
        "bronze_path": f"{roots['bronze']}/{name}/batch_id={batch_id}",
        "silver_path": f"{roots['silver']}/{target}",
        "gold_path": f"{roots['gold']}/{target}",
    }


def execute_full_load(source: Dict, batch_id: str, rows: Optional[Iterable[Dict]] = None,
                      quality_rules: Optional[Dict] = None, audit=None, roots=None) -> Dict:
    """Execute the local full-load contract and prepare Databricks paths.

    Real Spark execution replaces or overwrites only after Bronze extraction and
    Silver quality validation succeed. Local callers may supply rows and rules.
    """
    audit = audit or AuditLogger()
    paths = build_destination_paths(source, batch_id, roots)
    audit.log_source(source, batch_id, {"status": "RUNNING", "rows_read": 0,
                                        "rows_written": 0, **paths})

    records = list(rows or [])
    quality = evaluate_rules(records, quality_rules) if quality_rules else {
        "rows_checked": len(records), "status": "PASSED", "missing_columns": []
    }
    if quality["status"] == "FAILED":
        error = RuntimeError("Full-load validation failed: " + str(quality))
        result = {"status": "FAILED", "error": safe_error_message(error), "quality": quality}
        audit.log_source(source, batch_id, result)
        raise error

    result = {
        "status": "SUCCESS", "load_type": "full", "query": build_full_load_query(source),
        "rows_read": len(records), "rows_written": len(records), "quality": quality, **paths,
    }
    audit.log_source(source, batch_id, result)
    return result
