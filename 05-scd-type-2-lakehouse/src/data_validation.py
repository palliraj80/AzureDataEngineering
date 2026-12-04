"""Validation rules for customer Bronze and Silver data."""

import re
from typing import Dict, Iterable, List, Sequence


def validate_required_columns(rows: Iterable[Dict], required: Sequence[str]) -> List[str]:
    records = list(rows)
    if not records:
        return list(required)
    union = set().union(*(set(row.keys()) for row in records))
    return sorted(set(required) - union)


def validate_duplicate_keys(rows: Iterable[Dict], key_columns: Sequence[str]) -> int:
    seen = set()
    duplicate_count = 0
    for row in rows:
        key = tuple(row.get(column) for column in key_columns)
        if key in seen:
            duplicate_count += 1
        seen.add(key)
    return duplicate_count


def validate_email_format(rows: Iterable[Dict], regex: str) -> int:
    pattern = re.compile(regex)
    failures = 0
    for row in rows:
        email = row.get("email")
        if email is None or not pattern.match(str(email)):
            failures += 1
    return failures


def validate_nulls(rows: Iterable[Dict], columns: Sequence[str]) -> Dict[str, int]:
    return {
        column: sum(row.get(column) in (None, "") for row in rows)
        for column in columns
    }


def validate_scd_dimension(rows: Iterable[Dict], default_end_date: str = "9999-12-31") -> Dict:
    """Validate core SCD2 invariants for a reconstructed customer dimension."""
    records = list(rows)
    current_by_customer = {}
    overlaps = []
    duplicate_versions = []
    seen_versions = set()

    for row in records:
        customer_id = str(row.get("customer_id", ""))
        if row.get("is_current"):
            current_by_customer.setdefault(customer_id, 0)
            current_by_customer[customer_id] += 1

        natural_key = (
            customer_id,
            str(row.get("effective_start_date", "")),
            str(row.get("attribute_hash", "")),
        )
        if natural_key in seen_versions:
            duplicate_versions.append(natural_key)
        seen_versions.add(natural_key)

    for customer_id in sorted({str(row.get("customer_id", "")) for row in records}):
        if customer_id == "":
            continue
        versions = sorted(
            (row for row in records if str(row.get("customer_id", "")) == customer_id),
            key=lambda row: str(row.get("effective_start_date", "")),
        )
        previous_end = None
        for row in versions:
            start = str(row.get("effective_start_date", ""))
            end = str(row.get("effective_end_date", ""))
            if previous_end is not None and previous_end >= start:
                overlaps.append((customer_id, start))
            previous_end = end

    active_without_open_end = sum(
        1 for row in records
        if row.get("is_current") and str(row.get("effective_end_date")) != default_end_date
    )
    deleted_with_active_row = sum(
        1 for row in records
        if row.get("is_deleted") and row.get("is_current")
    )

    failed = bool(
        duplicate_versions
        or overlaps
        or active_without_open_end
        or deleted_with_active_row
        or any(count > 1 for count in current_by_customer.values())
    )
    return {
        "rows_checked": len(records),
        "duplicate_versions": len(set(duplicate_versions)),
        "overlaps": len(overlaps),
        "active_without_open_end": active_without_open_end,
        "deleted_with_active_row": deleted_with_active_row,
        "multiple_current_customers": sum(
            1 for count in current_by_customer.values() if count > 1
        ),
        "status": "FAILED" if failed else "PASSED",
    }


def evaluate_customer_quality(rows: Iterable[Dict], rules: Dict) -> Dict:
    """Return a structured quality result suitable for audit storage."""
    records = list(rows)
    required = validate_required_columns(records, rules.get("required_columns", []))
    duplicate_failures = validate_duplicate_keys(records, rules.get("unique_key", []))
    email_failures = validate_email_format(records, rules.get("email_regex", ".*"))
    null_failures = validate_nulls(records, rules.get("required_columns", []))

    failed = bool(required or duplicate_failures or email_failures or any(null_failures.values()))
    if rules.get("allow_duplicate_source_rows", False):
        failed = bool(required or email_failures or any(null_failures.values()))

    return {
        "rows_checked": len(records),
        "missing_columns": required,
        "duplicate_failures": duplicate_failures,
        "email_failures": email_failures,
        "null_failures": null_failures,
        "status": "FAILED" if failed else "PASSED",
    }
