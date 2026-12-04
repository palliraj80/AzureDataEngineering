/* Control tables are maintained by the metadata database owner. */
CREATE TABLE dbo.IngestionSourceMetadata (
    source_id INT IDENTITY(1,1) PRIMARY KEY,
    source_name NVARCHAR(128) NOT NULL,
    source_type NVARCHAR(32) NOT NULL,
    source_connection NVARCHAR(128) NOT NULL,
    database_name NVARCHAR(128) NULL,
    schema_name NVARCHAR(128) NOT NULL,
    table_name NVARCHAR(128) NOT NULL,
    load_type NVARCHAR(16) NOT NULL CHECK (load_type IN ('full','incremental')),
    watermark_column NVARCHAR(128) NULL,
    watermark_type NVARCHAR(32) NULL,
    business_key NVARCHAR(512) NULL,
    partition_columns NVARCHAR(512) NULL,
    target_layer NVARCHAR(16) NOT NULL DEFAULT 'silver',
    target_table NVARCHAR(128) NOT NULL,
    dq_profile NVARCHAR(64) NULL,
    batch_group INT NOT NULL DEFAULT 1,
    max_parallelism INT NOT NULL DEFAULT 1,
    is_enabled BIT NOT NULL DEFAULT 1,
    created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT uq_ingestion_source UNIQUE (source_connection, database_name, schema_name, table_name)
);

CREATE INDEX ix_metadata_active ON dbo.IngestionSourceMetadata (is_enabled, batch_group);
CREATE INDEX ix_metadata_environment ON dbo.IngestionSourceMetadata (source_connection, is_enabled);
GO

/* Add one row per source table. This sample is valid for SQL Server and Synapse control databases. */
CREATE OR ALTER PROCEDURE dbo.usp_GetActiveSourceMetadata
    @batch_group INT = NULL,
    @environment_name NVARCHAR(32) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SELECT source_id, source_name, source_type, source_connection, database_name,
           schema_name, table_name, load_type, watermark_column, watermark_type,
           business_key, partition_columns, target_layer, target_table,
           dq_profile, batch_group, max_parallelism, is_enabled
    FROM dbo.IngestionSourceMetadata
    WHERE is_enabled = 1
      AND (@batch_group IS NULL OR batch_group = @batch_group)
    ORDER BY batch_group, source_id;
END;
GO
