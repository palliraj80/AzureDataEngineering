CREATE TABLE dbo.IngestionExecution (
    batch_id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    adf_run_id NVARCHAR(128) NULL,
    environment_name NVARCHAR(32) NOT NULL,
    status NVARCHAR(16) NOT NULL,
    table_count INT NOT NULL,
    start_time DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    end_time DATETIME2 NULL,
    error_message NVARCHAR(MAX) NULL
);

CREATE TABLE dbo.IngestionAudit (
    audit_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_id UNIQUEIDENTIFIER NOT NULL,
    source_id INT NOT NULL,
    source_name NVARCHAR(128) NOT NULL,
    load_type NVARCHAR(16) NOT NULL,
    bronze_path NVARCHAR(1000) NULL,
    silver_path NVARCHAR(1000) NULL,
    rows_read BIGINT NULL,
    rows_written BIGINT NULL,
    rows_rejected BIGINT NULL,
    status NVARCHAR(16) NOT NULL,
    start_time DATETIME2 NOT NULL,
    end_time DATETIME2 NULL,
    retry_count INT NOT NULL DEFAULT 0,
    error_message NVARCHAR(MAX) NULL,
    CONSTRAINT fk_audit_execution FOREIGN KEY (batch_id)
        REFERENCES dbo.IngestionExecution(batch_id)
);

CREATE INDEX ix_audit_batch ON dbo.IngestionAudit (batch_id, status);
