# Project 04 - Metadata-Driven Data Ingestion Framework

A production-style Azure data engineering reference for ingesting 400+ SQL Server tables into a Bronze/Silver/Gold lakehouse.

## Stack

- Azure Data Factory for orchestration and source control
- Azure SQL Server or Azure SQL Database as the metadata and source system
- Azure Data Lake Storage Gen2 for Bronze, Silver, and Gold zones
- Databricks and PySpark for scalable transformations
- Delta Lake for ACID storage, schema evolution, and time travel

## What This Demonstrates

- Metadata controls source selection, load mode, key columns, watermarks, partitions, quality rules, and destinations
- Full-load and watermark-based incremental loads
- Restartable, auditable, idempotent executions
- Delta Bronze/Silver/Gold processing
- Null, duplicate, data type, and schema validation
- Fact and dimension processing in the Gold layer

## Structure

The architecture and flow are documented in `architecture/`. SQL definitions, ADF JSON examples, source code, notebooks, sample metadata, tests, and generated outputs are kept inside this project folder.

```text
config/       Metadata and quality definitions
sql/          Metadata, audit, and watermark schemas
adf/          ADF pipeline examples
src/          Testable Python/PySpark framework modules
notebooks/    Databricks entry points
sample_data/  Small local fixtures and examples
outputs/      Deployment notes and sample execution artifacts
tests/        Unit tests for core framework behavior
```

## Scaling Beyond 400 Tables

ADF should use metadata batch groups to divide sources across controlled foreach concurrency. The framework supports 400+ metadata rows without table-specific pipelines: metadata supplies the source connection, database/schema/table, load mode, watermark, business keys, target, partitioning, retry policy, and quality profile. Batch groups provide isolation for source systems and workload intensity.

The JSON catalog is a demonstration control-plane dataset. In production, `dbo.IngestionSourceMetadata` is the system of record and ADF lookup activities retrieve enabled rows dynamically. SQL changes require no ADF pipeline redeployment.

## Restart and Recovery

- A retry reruns the source with the committed watermark, not the pending candidate.
- A successful Delta MERGE commits the candidate watermark atomically.
- A failed MERGE or quality validation leaves committed state unchanged.
- ADF can restart an individual batch or source by batch/source ID.
- Bronze preserves source batch traceability and enables replay.

## Quick Start

1. Deploy SQL objects from `sql/` to a metadata database.
2. Load realistic source entries from `config/source_metadata.json`.
3. Import the ADF JSON examples or adapt the pipeline snippets to linked services.
4. Install dependencies and run unit tests: `python -m unittest discover -s tests -v`
5. Execute Databricks notebooks in Bronze, Silver, and Gold order.

> The SQL and ADF JSON files are infrastructure examples. The Python modules are executable locally with standard Python for metadata, watermark, audit, quality, and orchestration logic. Databricks-specific Spark paths are isolated in the notebooks and load modules.

See [architecture.md](architecture/architecture.md) and [ingestion-flow.md](architecture/ingestion-flow.md) for the full design.
