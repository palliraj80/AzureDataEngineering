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

Bronze and Silver use append or controlled merge writes. Gold uses a natural-version key containing customer ID, effective start date, and attribute hash. Production Delta MERGE operations should first expire current versions and then insert reconstructed historical versions.

## Security

Use Azure managed identity, Key Vault, private endpoints, and Unity Catalog or storage ACLs. Do not place source credentials in JSON or notebooks. Restrict Gold writes to the pipeline identity and expose reporting through a read-only identity.

## Operations

ADF retries transient failures and passes a stable batch ID. The batch ID is present in Bronze and Gold audit fields. Failed quality checks quarantine or reject a batch, and reruns use the same source window and deterministic keys.
