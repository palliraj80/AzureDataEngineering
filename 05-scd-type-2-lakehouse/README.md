# Project 05 - SCD Type 2 Lakehouse

This project demonstrates an end-to-end Slowly Changing Dimension Type 2 customer dimension using Azure Databricks, PySpark, Delta Lake, ADLS Gen2, SQL, and an Azure Data Factory orchestration example.

All data is synthetic. The implementation preserves a complete customer history, supports multiple attribute changes in one batch, handles late-arriving records, rejects or quarantines invalid source data where appropriate, and is rerunnable without duplicate dimension versions.

## SCD Type 1 vs Type 2

- **SCD Type 1** overwrites the existing attribute value and retains no history.
- **SCD Type 2** preserves every significant state as a separate version, with effective dates and a current-row flag.

This project uses Type 2:

- `customer_key` is the surrogate key for one version.
- `customer_id` is the stable business key.
- `effective_start_date` begins a version.
- `effective_end_date` ends a version.
- `is_current` identifies the active version.
- `attribute_hash` identifies the exact tracked attribute state.

## Architecture

```text
ADF
 |
 v
Bronze Delta - immutable source-shaped customer rows
 |
 v
Silver Delta - validated, deduplicated, hash-enriched changes
 |
 v
Timeline reconciliation - ordered source events
 |
 v
Gold Delta / SQL - customer SCD Type 2 dimension
```

See [architecture.md](architecture/architecture.md) and [scd-type-2-flow.md](architecture/scd-type-2-flow.md).

## Lifecycle Demonstration

1. Initial customer rows create one current version per customer.
2. Customer `1001` changes city in February and both email and segment in March.
3. The two updates produce two additional versions plus the initial version.
4. Customer `1002` receives a deleted flag and loses its current version.
5. Customer `1005` appears twice in the update batch; deduplication keeps one version.
6. A late-arriving customer `1001` event dated January 25 is inserted into the history timeline.
7. Rerunning the same batch reconstructs the same version keys and effective periods.

## Processing Rules

- Source duplicates are resolved by customer ID, effective date, and latest modification timestamp.
- Tracked attributes are normalized and hashed with SHA-256.
- Customer timelines are sorted by effective date and source timestamp.
- Consecutive unchanged states do not create a new version.
- Attribute changes expire the previous version the day before the change becomes effective.
- Deleted source events expire the active version and insert no deleted attribute version.
- Late-arriving events rebuild only affected customer timelines.
- Surrogate keys are deterministic across reruns.

## Repository Structure

- `config/`: customer source and lakehouse settings
- `sample_data/`: synthetic initial, update, and late-arriving CSV events
- `src/`: testable Python implementation, validation, and PySpark Delta adapter
- `notebooks/`: Databricks Bronze, Silver, and Gold entry points
- `sql/`: SQL dimension schema and validation queries
- `adf/`: Azure Data Factory pipeline example
- `tests/`: change detection, timeline, validation, and idempotency tests
- `outputs/`: sample lifecycle and validation artifacts

## Quick Start

Run local tests:

```bash
cd 05-scd-type-2-lakehouse
python -m unittest discover -s tests -v
```

Run the Python lifecycle with synthetic files:

```bash
python - <<'PY'
from src.data_ingestion import load_csv, ingest_customer_files
from src.scd_type_2 import apply_scd_type_2

initial = load_csv("sample_data/customers_initial.csv")
updates = load_csv("sample_data/customers_updates.csv")
late = load_csv("sample_data/customers_late_arriving.csv")

v1 = apply_scd_type_2([], initial, batch_id="initial")
v2 = apply_scd_type_2(v1, updates, batch_id="updates")
v3 = apply_scd_type_2(v2, late, batch_id="late")
print(len(v3), sum(row["is_current"] for row in v3))
PY
```

The Azure SQL and ADF artifacts are infrastructure examples. The Python modules are executable locally. Databricks requires a Databricks Runtime with PySpark and Delta Lake. The three notebooks implement Bronze append, Silver validation/deduplication, and affected-customer Gold timeline reconstruction. `src/pyspark_scd2.py` adapts the tested reconciliation core to Spark DataFrames and a Delta MERGE.

## Validation

Run source-quality checks with `evaluate_customer_quality` and inspect reconstructed history with `validate_scd_dimension`. The SQL file `sql/validation_queries.sql` contains equivalent Delta/SQL checks for duplicates, overlaps, open-end dates, and deleted active rows.
