"""Source ingestion utilities for Bronze and Silver customer datasets."""

import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List


def load_csv(path: str) -> List[Dict]:
    """Load a CSV fixture into normalized dictionaries."""
    with open(path, "r", encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def load_json(path: str) -> Dict:
    """Load project JSON configuration."""
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def normalize_customer(row: Dict, batch_id: str,
                       ingestion_timestamp: str = None) -> Dict:
    """Normalize source field names and add technical traceability columns."""
    normalized = dict(row)
    normalized["customer_id"] = str(normalized["customer_id"]).strip()
    normalized["is_deleted"] = str(normalized.get("is_deleted", "false")).lower() in {
        "true", "1", "yes", "y"
    }
    normalized["source_batch_id"] = batch_id
    normalized["source_ingested_at"] = ingestion_timestamp or datetime.now(timezone.utc).isoformat()
    for column in ("customer_name", "email", "city", "state", "customer_segment"):
        if column in normalized and isinstance(normalized[column], str):
            normalized[column] = " ".join(normalized[column].strip().split())
    return normalized


def ingest_customer_files(csv_paths: Iterable[str], batch_id: str) -> List[Dict]:
    """Read and combine initial, update, and late-arriving datasets."""
    rows = []
    for path in csv_paths:
        for row in load_csv(path):
            rows.append(normalize_customer(row, batch_id))
    return rows
