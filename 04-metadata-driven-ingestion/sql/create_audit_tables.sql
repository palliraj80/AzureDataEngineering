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
CREATE INDEX ix_audit_source_time ON dbo.IngestionAudit (source_id, start_time DESC);
GO

/* Starts a new execution batch. The GUID is also used as the ADF restart key. */
CREATE OR ALTER PROCEDURE dbo.usp_StartIngestionExecution
    @batch_id UNIQUEIDENTIFIER,
    @adf_run_id NVARCHAR(128) = NULL,
    @environment_name NVARCHAR(32),
    @table_count INT
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.IngestionExecution
        (batch_id, adf_run_id, environment_name, status, table_count, start_time)
    VALUES
        (@batch_id, @adf_run_id, @environment_name, 'RUNNING', @table_count, SYSUTCDATETIME());
END;
GO

/* Records or updates table-level execution status. */
CREATE OR ALTER PROCEDURE dbo.usp_UpsertIngestionAudit
    @batch_id UNIQUEIDENTIFIER,
    @source_id INT,
    @source_name NVARCHAR(128),
    @load_type NVARCHAR(16),
    @status NVARCHAR(16),
    @rows_read BIGINT = NULL,
    @rows_written BIGINT = NULL,
    @rows_rejected BIGINT = NULL,
    @retry_count INT = 0,
    @error_message NVARCHAR(MAX) = NULL,
    @bronze_path NVARCHAR(1000) = NULL,
    @silver_path NVARCHAR(1000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.IngestionAudit
        (batch_id, source_id, source_name, load_type, bronze_path, silver_path,
         rows_read, rows_written, rows_rejected, status, start_time, end_time,
         retry_count, error_message)
    VALUES
        (@batch_id, @source_id, @source_name, @load_type, @bronze_path, @silver_path,
         @rows_read, @rows_written, @rows_rejected, @status, SYSUTCDATETIME(),
         CASE WHEN @status IN ('SUCCESS','FAILED') THEN SYSUTCDATETIME() ELSE NULL END,
         @retry_count, LEFT(@error_message, 4000));
END;
GO

/* Finalizes batch status only after all table executions are recorded. */
CREATE OR ALTER PROCEDURE dbo.usp_FinalizeIngestionExecution
    @batch_id UNIQUEIDENTIFIER,
    @status NVARCHAR(16),
    @error_message NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.IngestionExecution
    SET status = @status,
        end_time = SYSUTCDATETIME(),
        error_message = LEFT(@error_message, 4000)
    WHERE batch_id = @batch_id;
END;
GO
