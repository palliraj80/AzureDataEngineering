"""Reusable data-quality checks for local rows and Spark adapters."""

from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Dict, Iterable, List


def null_check(rows: Iterable[Dict], column: str) -> int:
    values = list(rows)
    return sum(row.get(column) is None or str(row.get(column)).strip() == "" for row in values)


def duplicate_check(rows: Iterable[Dict], key_columns: List[str]) -> int:
    seen = set()
    duplicates = 0
    for row in rows:
        key = tuple(row.get(column) for column in key_columns)
        if key in seen:
            duplicates += 1
        seen.add(key)
    return duplicates


def schema_validation(rows: Iterable[Dict], required_columns: List[str]) -> List[str]:
    rows = list(rows)
    if not rows:
        return list(required_columns)

    union = set().union(*(set(row.keys()) for row in rows))
    return sorted(set(required_columns) - union)


def datatype_check(rows: Iterable[Dict], data_types: Dict[str, str]) -> Dict:
    """Validate common SQL/PySpark-compatible scalar types."""
    failures = {}
    for column, expected in data_types.items():
        count = 0
        for row in rows:
            value = row.get(column)
            if value is None:
                continue
            valid = True
            try:
                if expected == "integer":
                    int(value)
                elif expected == "decimal":
                    Decimal(str(value))
                elif expected == "datetime":
                    if not isinstance(value, (datetime,)):
                        datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                elif expected == "string":
                    valid = isinstance(value, str)
            except (TypeError, ValueError, InvalidOperation):
                valid = False
            if not valid:
                count += 1
        if count:
            failures[column] = count
    return failures


def evaluate_rules(rows: Iterable[Dict], rules: Dict) -> Dict:
    """Evaluate null, duplicate, schema, and data-type rules with thresholds."""
    records = list(rows)
    checked = len(records)
    null_failures = sum(null_check(records, column) for column in rules.get("null_checks", []))
    duplicate_failures = duplicate_check(records, rules.get("duplicate_keys", [])) if rules.get("duplicate_keys") else 0
    missing_columns = schema_validation(records, rules.get("required_columns", []))
    datatype_failures = datatype_check(records, rules.get("data_types", {}))

    failed_record_count = null_failures + duplicate_failures + sum(datatype_failures.values()) + len(missing_columns)
    fail_on_error = rules.get("fail_on_error", True)
    max_duplicates = float(rules.get("max_duplicate_percentage", 0.0))
    max_nulls = float(rules.get("max_null_percentage", 0.0))

    duplicate_pct = (duplicate_failures / checked * 100) if checked else 0.0
    null_pct = (null_failures / checked * 100) if checked else 0.0
    threshold_failed = duplicate_pct > max_duplicates or null_pct > max_nulls

    should_fail = fail_on_error and (failed_record_count > 0 or missing_columns or threshold_failed)
    return {
        "rows_checked": checked,
        "null_failures": null_failures,
        "duplicate_failures": duplicate_failures,
        "missing_columns": missing_columns,
        "datatype_failures": datatype_failures,
        "duplicate_percentage": round(duplicate_pct, 4),
        "null_percentage": round(null_pct, 4),
        "status": "FAILED" if should_fail else "PASSED",
    }
