# Architecture

## Logical Components

```mermaid
flowchart LR
    S[SQL Server Sources] -->|Linked service and table metadata| A[Azure Data Factory]
    A -->|Parameters and batch control| D[Databricks PySpark]
    D -->|Append or MERGE| B[(ADLS Gen2 Bronze)]
    B --> V[Schema and quality validation]
    V -->|Validated and deduplicated| X[(ADLS Gen2 Silver)]
    X --> G[Fact and dimension processing]
    G --> Y[(ADLS Gen2 Gold)]
    A -->|Execution and audit| M[(Metadata SQL Database)]
    D -->|Watermarks and errors| M
```

## Medallion Zones

- **Bronze:** immutable or append-only source records, technical ingestion columns, source batch ID, and extraction timestamp.
- **Silver:** conforming schema, type-safe records, deduplicated data, quality status, and business keys.
- **Gold:** curated facts and dimensions optimized for reporting and downstream analytics.

## Scalability

ADF reads source metadata into a foreach loop. Parallelism is constrained by metadata fields such as `batch_group`, `max_parallelism`, and `source_connection`. Databricks pools or separate jobs isolate heavy tables from small tables. 400+ tables are handled through parameterized pipelines and one metadata-driven notebook, not table-specific implementations.

## Reliability

Every batch receives a unique `batch_id`. Writes use per-table paths and Delta Lake transactions. Incremental tables use a monotonically increasing watermark. Full and incremental loads use MERGE semantics where applicable to make reruns idempotent. Failed sources do not automatically block independent table executions.

## Security and Operations

Use managed identities, Azure Key Vault, private endpoints, and least-privilege data lake roles. Store secrets outside metadata and source configuration. Use ADF and Databricks logging, alert rules, DQ result tables, and retry policies. Tables with schema drift are quarantined or approved through a controlled schema evolution process.
