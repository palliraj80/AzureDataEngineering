# Deployment Guide

## 1. Provision Azure resources

Provision a storage account with a hierarchical namespace, Azure SQL metadata database, SQL Server sources, ADF, an Azure Key Vault, and a Databricks workspace. Grant ADF managed identity, Databricks managed identity, and source accounts least-privilege access.

## 2. Configure secrets

Store source connection strings or secret-backed linked-service credentials in Key Vault. Never place passwords in JSON, notebooks, or Git. Configure ADF linked services to use managed identities or Key Vault references.

## 3. Deploy control SQL

Apply the SQL files in this order:

1. `create_metadata_tables.sql`
2. `create_audit_tables.sql`
3. `create_watermark_tables.sql`
4. `seed_metadata.sql`

Extend `IngestionSourceMetadata` for additional 400+ table entries instead of adding pipelines per table.

## 4. Configure data lake paths

Create Bronze, Silver, Gold, checkpoint, and rejected containers or folders. Configure Unity Catalog or Hive-compatible external locations according to workspace security policy.

## 5. Import ADF examples

The ADF JSON files are ARM-style pipeline model examples. Create their linked services and datasets in ADF, replace parameter names, then import or translate the activities. The lookup and foreach patterns demonstrate the intended orchestration contract; they are not deployable without linked-service IDs and workspace configuration.

## 6. Deploy Databricks notebooks

Import the three numbered notebooks into a workspace folder. Install a cluster/runtime that supports PySpark and Delta Lake. Bind secrets to Key Vault-backed scopes or Unity Catalog credentials.

## 7. Run validation

Run `python -m unittest discover -s tests -v`. Import the SQL, execute a small batch group, verify audit rows, then verify Silver and Gold Delta tables. Enable alerting on `FAILED` executions and `FAILED_RETRYABLE` watermarks.

## Production controls

- Partition metadata by batch and source rate.
- Bound ADF foreach concurrency.
- Commit watermarks only after a successful Delta MERGE.
- Quarantine rejected records while preserving a traceable batch ID.
- Disallow schema drift unless explicitly approved.
- Retain audit records for the configured retention period.
