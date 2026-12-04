"""Dynamic metadata reader for JSON and SQL-backed control planes.

The JSON reader is intentionally complete and usable for local demonstrations.
In Azure, a metadata provider can expose the same ``list_active_sources``
contract by querying ``dbo.IngestionSourceMetadata`` through pyodbc or JDBC.
"""

import json
from copy import deepcopy
from typing import Dict, Iterable, List, Optional


REQUIRED_FIELDS = {
    "source_id", "source_name", "source_connection", "database_name",
    "schema_name", "table_name", "load_type", "business_key", "target_table",
    "is_enabled", "batch_group",
}


def load_json(path: str) -> Dict:
    """Load and minimally validate a JSON configuration document."""
    with open(path, "r", encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError("Metadata root must be a JSON object")
    if not isinstance(payload.get("sources"), list):
        raise ValueError("Metadata document must contain a 'sources' array")
    return payload


def validate_source(source: Dict) -> None:
    """Validate one source entry before orchestration starts."""
    if not isinstance(source, dict):
        raise ValueError("Every source metadata entry must be an object")

    missing = REQUIRED_FIELDS - set(source)
    if missing:
        name = source.get("source_name", "unknown-source")
        raise ValueError(f"Source '{name}' missing required fields: {sorted(missing)}")

    if source["load_type"] not in {"full", "incremental"}:
        raise ValueError(f"Invalid load_type for {source['source_name']}: {source['load_type']}")
    if source["load_type"] == "incremental" and not source.get("watermark_column"):
        raise ValueError(f"Incremental source lacks watermark_column: {source['source_name']}")
    if not isinstance(source["business_key"], list) or not source["business_key"]:
        raise ValueError(f"Source '{source['source_name']}' must define a business_key")
    if not isinstance(source["batch_group"], int) or source["batch_group"] < 1:
        raise ValueError(f"Source '{source['source_name']}' has invalid batch_group")


def normalize_source(source: Dict) -> Dict:
    """Apply defaults while preserving explicit metadata overrides."""
    normalized = deepcopy(source)
    normalized.setdefault("source_type", "sql_server")
    normalized.setdefault("partition_columns", [])
    normalized.setdefault("target_layer", "silver")
    normalized.setdefault("dq_profile", "transactional")
    normalized.setdefault("max_parallelism", 1)
    normalized.setdefault("retry_count", 3)
    normalized.setdefault("retry_backoff_seconds", 30)
    normalized.setdefault("schema_evolution", "block")
    return normalized


def get_active_sources(metadata_path: str, batch_group: Optional[int] = None,
                       environment: str = "dev") -> List[Dict]:
    """Read active metadata entries, optionally filtering by batch and environment."""
    payload = load_json(metadata_path)
    configured_environment = payload.get("environment", environment)

    active = []
    for source in payload["sources"]:
        validate_source(source)
        normalized = normalize_source(source)
        group_matches = batch_group is None or normalized["batch_group"] == batch_group
        environment_matches = normalized.get("environment", configured_environment) in {environment, "all"}
        if normalized["is_enabled"] and group_matches and environment_matches:
            active.append(normalized)

    return sorted(active, key=lambda item: (item["batch_group"], item["source_id"]))


def split_by_batch(sources: Iterable[Dict]) -> Dict[int, List[Dict]]:
    """Group metadata so ADF or a scheduler can enforce bounded parallelism."""
    batches: Dict[int, List[Dict]] = {}
    for source in sources:
        batches.setdefault(source["batch_group"], []).append(source)
    return dict(sorted(batches.items()))


def build_source_query(source: Dict, watermark: Optional[str] = None,
                       high_watermark: Optional[str] = None) -> str:
    """Build a bounded SQL Server query from source metadata."""
    qualified = f"[{source['database_name']}].[{source['schema_name']}].[{source['table_name']}]"
    if source["load_type"] == "full":
        return f"SELECT * FROM {qualified};"

    column = source["watermark_column"]
    clauses = []
    if watermark:
        clauses.append(f"[{column}] > '{watermark}'")
    if high_watermark:
        clauses.append(f"[{column}] <= '{high_watermark}'")
    predicate = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    return f"SELECT * FROM {qualified}{predicate} ORDER BY [{column}] OPTION (MAXDOP 4);"
