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
