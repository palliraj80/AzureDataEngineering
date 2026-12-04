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
