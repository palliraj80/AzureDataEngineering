"""Full-load execution contract. Databricks jobs provide the Spark implementation."""

from typing import Dict
from audit_logger import AuditLogger


def build_full_load_query(source: Dict) -> str:
    """Build a parameterized source query for a full load."""
    return f"SELECT * FROM {source['database_name']}.{source['schema_name']}.{source['table_name']}"


def execute_full_load(source: Dict, batch_id: str, audit=None) -> Dict:
    """Model the full-load lifecycle for tests and orchestration adapters."""
    audit = audit or AuditLogger()
    audit.log_source(source, batch_id, {"status": "RUNNING", "rows_read": 0, "rows_written": 0})

    # Databricks replaces or atomically overwrites the target partition.
    # The real pipeline reads build_full_load_query(source) and writes the
    # returned records to Bronze, then Silver, before publishing Gold.
    return {
        "load_type": "full",
        "query": build_full_load_query(source),
        "bronze_path": f"/bronze/{source['source_name']}",
        "silver_path": f"/silver/{source['target_table']}",
    }
