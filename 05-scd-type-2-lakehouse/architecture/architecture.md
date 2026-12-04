# Architecture

## Logical Components

```mermaid
flowchart LR
    A[ADF Incremental Trigger] --> B[Bronze Customer Delta]
    B --> C[Silver Validation and Deduplication]
    C --> D[Affected Customer Timeline]
    D --> E[Delta MERGE Gold Dimension]
    E --> F[SQL Dimension Validation]
    D --> G[Audit and Batch Log]
```

## Medallion Design

### Bronze

- Stores source-shaped customer records.
- Appends data into batch-qualified Delta paths.
- Preserves source effective date and modification timestamp.
- Adds ingestion timestamp and source batch ID.

### Silver

- Applies required-column and email checks.
- Deduplicates by customer ID and effective date.
- Keeps the latest source timestamp for duplicate events.
- Canonicalizes tracked attributes.
- Calculates a stable SHA-256 attribute hash.

### Gold

- Builds complete historical customer versions.
- Generates deterministic surrogate keys.
- Maintains effective start and end dates.
- Maintains a current-row flag and deleted status.
- Supports complete reruns and late-arriving changes.

## Delta Lake Processing

Bronze uses append writes partitioned by source batch. Silver uses controlled append writes after schema validation, deduplication, normalization, and hash enrichment; deleted records remain in Silver so Gold can process tombstones. Gold rebuilds only affected customer timelines, then merges reconstructed versions by customer ID, effective start date, and attribute hash. Reruns update or insert the same natural versions and remove stale versions for affected customers, preventing duplicates while supporting backdated changes.

The notebook and `src/pyspark_scd2.py` adapter use `collect` on the affected Silver key set. This keeps the timeline operation understandable and bounded; high-volume deployments can partition affected keys or use a cluster-side window implementation before increasing the batch scope.

## Security

Use Azure managed identity, Key Vault, private endpoints, and Unity Catalog or storage ACLs. Do not place source credentials in JSON or notebooks. Restrict Gold writes to the pipeline identity and expose reporting through a read-only identity.

## Operations

ADF retries transient failures and passes a stable batch ID. The batch ID is present in Bronze and Gold audit fields. Failed quality checks quarantine or reject a batch, and reruns use the same source window and deterministic keys.
