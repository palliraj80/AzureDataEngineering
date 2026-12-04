/*
  SQL Server demonstration schema for SCD Type 2 customer dimensions.
  In Databricks/Delta, create the equivalent managed or external Delta table
  using the same column names and keys.
*/

CREATE TABLE dbo.dim_customer_scd2 (
    customer_key CHAR(32) NOT NULL,
    customer_id NVARCHAR(64) NOT NULL,
    customer_name NVARCHAR(255) NULL,
    email NVARCHAR(255) NULL,
    city NVARCHAR(128) NULL,
    state NVARCHAR(16) NULL,
    customer_segment NVARCHAR(64) NULL,
    effective_start_date DATE NOT NULL,
    effective_end_date DATE NOT NULL,
    is_current BIT NOT NULL CONSTRAINT df_dim_customer_current DEFAULT (1),
    is_deleted BIT NOT NULL CONSTRAINT df_dim_customer_deleted DEFAULT (0),
    attribute_hash CHAR(64) NOT NULL,
    last_modified DATETIME2 NULL,
    source_batch_id NVARCHAR(128) NULL,
    created_at DATETIME2 NOT NULL CONSTRAINT df_dim_customer_created DEFAULT SYSUTCDATETIME(),
    updated_at DATETIME2 NOT NULL CONSTRAINT df_dim_customer_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_dim_customer_scd2 PRIMARY KEY (customer_key),
    CONSTRAINT uq_dim_customer_version UNIQUE (
        customer_id, effective_start_date, attribute_hash
    )
);

CREATE INDEX ix_dim_customer_current
    ON dbo.dim_customer_scd2 (customer_id, is_current, effective_start_date);

CREATE INDEX ix_dim_customer_effective
    ON dbo.dim_customer_scd2 (customer_id, effective_start_date, effective_end_date);
GO

/* Two-step logical merge pattern used by the Delta and SQL implementations. */
CREATE OR ALTER PROCEDURE dbo.usp_ExpireCustomerVersions
    @batch_id NVARCHAR(128),
    @effective_date DATE
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.dim_customer_scd2
    SET effective_end_date = DATEADD(DAY, -1, @effective_date),
        is_current = 0,
        source_batch_id = @batch_id,
        updated_at = SYSUTCDATETIME()
    WHERE is_current = 1;
END;
GO
