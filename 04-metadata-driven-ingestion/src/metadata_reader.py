"""Reads and validates source metadata for the ingestion framework."""

import json
from pathlib import Path
from typing import Dict, Iterable, List


REQUIRED_FIELDS = {
    "source_id", "source_name", "source_connection", "schema_name",
    "table_name", "load_type", "business_key", "target_table", "is_enabled",
}


def load_json(path: str) -> Dict:
    """Load a JSON configuration file."""
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def get_active_sources(metadata_path: str, batch_group: int = None) -> List[Dict]:
    """Return enabled source entries, optionally filtered by batch group."""
    payload = load_json(metadata_path)
    sources = payload.get("sources", [])

    active = []
    for source in sources:
        missing = REQUIRED_FIELDS - source.keys()
        if missing:
            raise ValueError(f"Source {source.get('source_name', '<unknown>')} missing: {sorted(missing)}")
        if source["load_type"] not in {"full", "incremental"}:
            raise ValueError(f"Invalid load_type for {source['source_name']}: {source['load_type']}")
        if source["load_type"] == "incremental" and not source.get("watermark_column"):
            raise ValueError(f"Incremental source lacks watermark: {source['source_name']}")
        if source["is_enabled"] and (batch_group is None or source["batch_group"] == batch_group):
            active.append(source)
    return active
