# Metadata-Driven Ingestion Flow

## 1. Discover Active Tables

ADF invokes a lookup against `IngestionSourceMetadata` and filters rows by environment, enabled status, load mode, and batch group.

## 2. Create an Execution Batch

The controller creates an execution record containing `batch_id`, pipeline run ID, environment, and table count. Audit rows track the source, destination, start time, status, row count, and error details.

## 3. Process Each Table

For each metadata row:

1. Resolve the source query and destination path.
2. Read the last successful watermark for incremental loads.
3. Extract changed rows using the configured partition or watermark column.
4. Write raw records to Bronze in append or overwrite mode.
5. Apply the declared schema and data quality rules in Silver.
6. Update Gold facts and dimensions.
7. Commit the watermark only after successful quality and write operations.

## 4. Full Load

Full loads use a deterministic staging name and atomic Delta replace or partition overwrite. The target is never overwritten until the Bronze and Silver validations succeed.

## 5. Incremental Load

```sql
WHERE modified_at > @last_watermark
  AND modified_at <= @current_watermark
ORDER BY modified_at
```

The high watermark is calculated from source data and held in a staging variable. It advances only after a successful target MERGE. Failed executions keep the old watermark.

## 6. Data Quality

All quality results are written to audit or DQ tables. Critical failures abort the table or route bad records to quarantine. Warning rules do not block success unless configured that threshold is exceeded.

## 7. Restartability

A rerun creates a new batch. Bronze writes remain traceable by batch ID. Incremental MERGE deduplicates by business key and only advances the watermark after success. Full loads can overwrite the same deterministic partition or replace the Delta target safely.

## 8. Failure Handling

ADF retries transient source failures, Databricks retries expired cluster/network operations, and Python raises an execution-specific exception with a source table name and batch ID. Audit status becomes `FAILED`, with truncated operational error text and a retry token for restart.
