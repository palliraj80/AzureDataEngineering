"""Data quality checks shared by local tests and Spark notebook adapters."""

from typing import Dict, Iterable, List


def null_check(rows: Iterable[Dict], column: str) -> int:
    values = list(rows)
    return sum(row.get(column) is None for row in values)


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
        return []
    missing = set(required_columns)
    for row in rows:
        missing -= set(row.keys())
        if not missing:
            break
    return sorted(missing)


def evaluate_rules(rows: Iterable[Dict], rules: Dict) -> Dict:
    """Evaluate null, duplicate, and schema rules and return a structured result."""
    rows = list(rows)
    null_failures = sum(null_check(rows, column) for column in rules.get("null_checks", []))
    duplicate_failures = sum(
        duplicate_check(rows, rules.get("duplicate_keys", [column]))
        for column in rules.get("duplicate_keys", [])
    ) if rules.get("duplicate_keys") else 0
    missing_columns = schema_validation(rows, rules.get("required_columns", []))

    failed = null_failures + duplicate_failures + len(missing_columns)
    return {
        "rows_checked": len(rows),
        "null_failures": null_failures,
        "duplicate_failures": duplicate_failures,
        "missing_columns": missing_columns,
        "status": "FAILED" if failed and rules.get("fail_on_error", False) else "PASSED",
    }
