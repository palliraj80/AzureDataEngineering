"""Change detection utilities for SCD Type 2 customer dimensions.

The functions operate on ordinary dictionaries for local tests and return
Spark-ready column expressions or records in the Databricks notebook layer.
"""

import hashlib
import json
from datetime import date, datetime
from typing import Dict, Iterable, List, Sequence


DEFAULT_TRACKED_ATTRIBUTES = [
    "customer_name", "email", "city", "state", "customer_segment"
]


def normalize_text(value):
    """Normalize only presentation whitespace; do not silently alter identifiers."""
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def attribute_hash(record: Dict, tracked_attributes: Sequence[str] = None) -> str:
    """Return a stable SHA-256 hash of all explicitly tracked dimensions."""
    attributes = tracked_attributes or DEFAULT_TRACKED_ATTRIBUTES
    payload = {
        attribute: normalize_text(record.get(attribute))
        for attribute in attributes
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_date(value) -> date:
    """Convert ISO dates or timestamps to a date value."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    return date.fromisoformat(text[:10])


def parse_timestamp(value) -> str:
    """Normalize timestamps to lexicographically sortable ISO text."""
    if value is None:
        return "1900-01-01T00:00:00Z"
    text = str(value).strip()
    return text.replace(" ", "T")


def deduplicate_source(source_rows: Iterable[Dict]) -> List[Dict]:
    """Keep one latest source row per customer/effective-date combination."""
    latest = {}
    for row in source_rows:
        record = dict(row)
        customer_id = normalize_text(record.get("customer_id"))
        if customer_id is None:
            continue
        effective_date = str(parse_date(record["effective_date"]))
        key = (customer_id, effective_date)
        modified = parse_timestamp(record.get("last_modified"))
        candidate = dict(record)
        candidate["effective_date"] = effective_date
        candidate["last_modified"] = modified
        existing = latest.get(key)
        if existing is None or modified > parse_timestamp(existing.get("last_modified")):
            latest[key] = candidate
    return sorted(latest.values(), key=lambda row: (
        normalize_text(row["customer_id"]), parse_date(row["effective_date"]),
        parse_timestamp(row["last_modified"])
    ))


def classify_change(previous_hash: str, current_hash: str) -> str:
    """Classify a consecutive customer state transition."""
    if previous_hash is None:
        return "NEW"
    if previous_hash == current_hash:
        return "UNCHANGED"
    return "ATTRIBUTE_CHANGE"


def get_change_type(existing_record: Dict, source_record: Dict,
                    tracked_attributes: Sequence[str] = None) -> str:
    """Compare the current and incoming attribute payloads."""
    if existing_record is None:
        return "NEW"
    old_hash = attribute_hash(existing_record, tracked_attributes)
    new_hash = attribute_hash(source_record, tracked_attributes)
    return classify_change(old_hash, new_hash)
