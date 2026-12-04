"""SCD Type 2 reconciliation for customer dimension records.

This implementation rebuilds timelines only for affected customer keys.
It is deliberately not a one-condition MERGE: source events are deduplicated,
sorted, collapsed for unchanged states, and converted into effective periods
before a Delta MERGE or SQL output is applied.
"""

from datetime import timedelta
from typing import Dict, Iterable, List, Sequence

from change_detection import (attribute_hash, deduplicate_source,
                              parse_date, parse_timestamp)
from surrogate_key import enrich_surrogate_key


DEFAULT_END_DATE = "9999-12-31"


def _is_deleted(record: Dict) -> bool:
    value = record.get("is_deleted", False)
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "yes", "y"}


def _event_from_existing(record: Dict) -> Dict:
    """Convert a historical dimension row into a source-like timeline event."""
    event = dict(record)
    event["effective_date"] = str(record.get("effective_start_date") or record["effective_date"])
    event["last_modified"] = parse_timestamp(record.get("last_modified") or record.get("effective_start_date"))
    event["is_deleted"] = bool(record.get("is_deleted", False))
    return event


def _combine_events(existing_rows: Iterable[Dict], incoming_rows: Iterable[Dict]) -> List[Dict]:
    """Combine existing and incoming events and keep one latest event per date."""
    events = {}
    for row in existing_rows:
        event = _event_from_existing(row)
        key = (str(event["customer_id"]), str(parse_date(event["effective_date"])))
        events[key] = event

    # Incoming source events override existing timeline anchors from the same date.
    for row in deduplicate_source(incoming_rows):
        event = dict(row)
        key = (str(event["customer_id"]), str(parse_date(event["effective_date"])))
        previous = events.get(key)
        if previous is None or parse_timestamp(event.get("last_modified")) >= parse_timestamp(previous.get("last_modified")):
            events[key] = event

    return sorted(events.values(), key=lambda row: (
        str(row["customer_id"]), parse_date(row["effective_date"]),
        parse_timestamp(row.get("last_modified"))
    ))


def build_customer_timeline(existing_rows: Iterable[Dict], incoming_rows: Iterable[Dict],
                            tracked_attributes: Sequence[str], default_end_date: str,
                            salt: str = "customer-scd2") -> List[Dict]:
    """Build complete SCD Type 2 versions for one or more affected customers."""
    existing_rows = list(existing_rows)
    incoming_rows = list(incoming_rows)
    if not incoming_rows:
        return [dict(row) for row in existing_rows]

    affected = sorted({str(row["customer_id"]) for row in incoming_rows})

    existing_by_customer = {}
    for row in existing_rows:
        existing_by_customer.setdefault(str(row["customer_id"]), []).append(row)

    incoming_by_customer = {}
    for row in deduplicate_source(incoming_rows):
        incoming_by_customer.setdefault(str(row["customer_id"]), []).append(row)

    output = []
    all_customers = set(existing_by_customer) | set(incoming_by_customer)
    for customer_id in sorted(all_customers):
        if customer_id not in affected:
            output.extend(dict(row) for row in existing_by_customer.get(customer_id, []))
            continue

        events = _combine_events(existing_by_customer.get(customer_id, []),
                                 incoming_by_customer.get(customer_id, []))
        active_version = None
        versions = []

        for event in events:
            effective_date = str(parse_date(event["effective_date"]))
            deleted = _is_deleted(event)

            if deleted:
                if active_version is not None:
                    active_version["effective_end_date"] = str(parse_date(effective_date) - timedelta(days=1))
                    active_version["is_current"] = False
                    active_version["is_deleted"] = False
                active_version = None
                continue

            current_hash = attribute_hash(event, tracked_attributes)

            if active_version is not None:
                if active_version["attribute_hash"] == current_hash:
                    continue
                active_version["effective_end_date"] = str(parse_date(effective_date) - timedelta(days=1))
                active_version["is_current"] = False

            version = {
                "customer_id": str(customer_id),
                "customer_name": event.get("customer_name"),
                "email": event.get("email"),
                "city": event.get("city"),
                "state": event.get("state"),
                "customer_segment": event.get("customer_segment"),
                "effective_start_date": effective_date,
                "effective_end_date": default_end_date,
                "is_current": True,
                "is_deleted": False,
                "attribute_hash": current_hash,
                "last_modified": parse_timestamp(event.get("last_modified")),
            }
            version = enrich_surrogate_key(version, salt)
            versions.append(version)
            active_version = version

        for index, version in enumerate(versions):
            if version["effective_end_date"] == default_end_date:
                version["is_current"] = active_version is version

        output.extend(versions)

    return output


def apply_scd_type_2(existing_rows: Iterable[Dict], incoming_rows: Iterable[Dict],
                     tracked_attributes: Sequence[str] = None,
                     batch_id: str = "local-batch", default_end_date: str = DEFAULT_END_DATE,
                     salt: str = "customer-scd2") -> List[Dict]:
    """Public local implementation used by tests and notebook helpers."""
    existing = list(existing_rows)
    incoming = list(incoming_rows)
    attributes = tracked_attributes or [
        "customer_name", "email", "city", "state", "customer_segment"
    ]

    if not incoming:
        return [dict(row) for row in existing]

    result = build_customer_timeline(
        existing, incoming, attributes, default_end_date, salt
    )
    affected_ids = {str(row["customer_id"])
                     for row in incoming if str(row.get("customer_id", "")).strip()}
    for row in result:
        if str(row["customer_id"]) in affected_ids:
            row["source_batch_id"] = batch_id
        row["is_deleted"] = bool(row.get("is_deleted", False))
    return sorted(result, key=lambda row: (
        str(row["customer_id"]), parse_date(row["effective_start_date"])
    ))


def split_expire_and_insert(existing_rows: Iterable[Dict], incoming_rows: Iterable[Dict]) -> Dict:
    """Explain the Delta MERGE shape for interviews and SQL examples."""
    existing_keys = {str(row["customer_id"]) for row in existing_rows}
    incoming_keys = {str(row["customer_id"]) for row in incoming_rows}
    return {
        "expire_keys": sorted(existing_keys & incoming_keys),
        "insert_keys": sorted(incoming_keys),
        "operation": "expire current versions, then insert incoming historical versions",
    }
