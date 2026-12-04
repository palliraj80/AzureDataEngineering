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

CREATE INDEX ix_dq_batch_source ON dbo.IngestionDataQuality (batch_id, source_id);
GO

/* Atomically stages and commits the high-water value after a successful MERGE. */
CREATE OR ALTER PROCEDURE dbo.usp_StageAndCommitWatermark
    @source_id INT,
    @watermark_column NVARCHAR(128),
    @candidate_watermark NVARCHAR(128),
    @batch_id UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    BEGIN TRAN;
    IF NOT EXISTS (SELECT 1 FROM dbo.IngestionWatermark WHERE source_id = @source_id)
    BEGIN
        INSERT INTO dbo.IngestionWatermark
            (source_id, watermark_column, last_watermark, pending_watermark,
             last_successful_batch, last_updated, status)
        VALUES
            (@source_id, @watermark_column, '1900-01-01T00:00:00Z', @candidate_watermark,
             @batch_id, SYSUTCDATETIME(), 'READY');
    END
    ELSE
    BEGIN
        UPDATE dbo.IngestionWatermark
        SET pending_watermark = @candidate_watermark,
            status = 'COMMITTING',
            last_updated = SYSUTCDATETIME()
        WHERE source_id = @source_id;

        UPDATE dbo.IngestionWatermark
        SET last_watermark = pending_watermark,
            pending_watermark = NULL,
            last_successful_batch = @batch_id,
            status = 'READY',
            last_updated = SYSUTCDATETIME()
        WHERE source_id = @source_id;
    END
    COMMIT TRAN;
END;
GO

/* Clears only pending state; committed restart state remains unchanged. */
CREATE OR ALTER PROCEDURE dbo.usp_RollbackPendingWatermark
    @source_id INT
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.IngestionWatermark
    SET pending_watermark = NULL,
        status = 'FAILED_RETRYABLE',
        last_updated = SYSUTCDATETIME()
    WHERE source_id = @source_id;
END;
GO
