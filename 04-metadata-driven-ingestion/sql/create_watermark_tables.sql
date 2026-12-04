CREATE TABLE dbo.IngestionWatermark (
    source_id INT NOT NULL PRIMARY KEY,
    watermark_column NVARCHAR(128) NOT NULL,
    last_watermark NVARCHAR(128) NOT NULL,
    pending_watermark NVARCHAR(128) NULL,
    last_successful_batch UNIQUEIDENTIFIER NULL,
    last_updated DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    status NVARCHAR(16) NOT NULL DEFAULT 'READY'
);

CREATE TABLE dbo.IngestionDataQuality (
    dq_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_id UNIQUEIDENTIFIER NOT NULL,
    source_id INT NOT NULL,
    rule_type NVARCHAR(32) NOT NULL,
    rule_name NVARCHAR(128) NOT NULL,
    records_checked BIGINT NOT NULL,
    records_failed BIGINT NOT NULL,
    threshold_percentage DECIMAL(9,4) NULL,
    status NVARCHAR(16) NOT NULL,
    evaluated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
