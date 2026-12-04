/* Example metadata seed for the JSON catalog. Execute once per control database. */
SET NOCOUNT ON;
MERGE dbo.IngestionSourceMetadata AS target
USING (VALUES
    (1,N'erp_sales_orders',N'sql_server',N'ERP_SQL',N'ERP',N'Sales',N'Orders',N'incremental',N'ModifiedAt',N'datetime',N'["OrderId"]',N'["OrderDate"]',N'silver',N'fact_orders',N'transactional',1,4),
    (2,N'erp_sales_order_lines',N'sql_server',N'ERP_SQL',N'ERP',N'Sales',N'OrderLines',N'incremental',N'ModifiedAt',N'datetime',N'["OrderLineId"]',N'["OrderDate"]',N'silver',N'fact_order_lines',N'transactional',1,4),
    (3,N'crm_customers',N'sql_server',N'CRM_SQL',N'CRM',N'dbo',N'Customers',N'incremental',N'UpdatedAt',N'datetime',N'["CustomerId"]',N'["RegionCode"]',N'silver',N'dim_customer',N'dimension',2,3),
    (4,N'crm_contacts',N'sql_server',N'CRM_SQL',N'CRM',N'dbo',N'Contacts',N'incremental',N'UpdatedAt',N'datetime',N'["ContactId"]',N'["AccountId"]',N'silver',N'dim_contact',N'dimension',2,3),
    (5,N'crm_accounts',N'sql_server',N'CRM_SQL',N'CRM',N'dbo',N'Accounts',N'full',NULL,NULL,N'["AccountId"]',N'[]',N'silver',N'dim_account',N'dimension',2,2),
    (6,N'finance_currency',N'sql_server',N'FINANCE_SQL',N'Finance',N'Reference',N'Currencies',N'full',NULL,NULL,N'["CurrencyCode"]',N'[]',N'silver',N'dim_currency',N'reference',3,2),
    (7,N'finance_exchange_rates',N'sql_server',N'FINANCE_SQL',N'Finance',N'Reference',N'ExchangeRates',N'incremental',N'EffectiveDate',N'date',N'["CurrencyCode","EffectiveDate"]',N'["EffectiveDate"]',N'silver',N'fact_exchange_rate',N'transactional',3,3),
    (8,N'finance_invoices',N'sql_server',N'FINANCE_SQL',N'Finance',N'dbo',N'Invoices',N'incremental',N'ModifiedAt',N'datetime',N'["InvoiceId"]',N'["InvoiceDate"]',N'silver',N'fact_invoice',N'transactional',3,4),
    (9,N'hr_employees',N'sql_server',N'HR_SQL',N'HR',N'dbo',N'Employees',N'incremental',N'UpdatedAt',N'datetime',N'["EmployeeId"]',N'["DepartmentCode"]',N'silver',N'dim_employee',N'dimension',4,3),
    (10,N'inventory_products',N'sql_server',N'ERP_SQL',N'ERP',N'Inventory',N'Products',N'incremental',N'ModifiedAt',N'datetime',N'["ProductId"]',N'["CategoryCode"]',N'silver',N'dim_product',N'dimension',4,4),
    (11,N'inventory_stock_transactions',N'sql_server',N'ERP_SQL',N'ERP',N'Inventory',N'StockTransactions',N'incremental',N'ModifiedAt',N'datetime',N'["TransactionId"]',N'["WarehouseCode"]',N'silver',N'fact_inventory_movement',N'transactional',4,4),
    (12,N'warehouse_locations',N'sql_server',N'ERP_SQL',N'ERP',N'Inventory',N'Locations',N'full',NULL,NULL,N'["LocationId"]',N'[]',N'silver',N'dim_location',N'reference',4,2)
) AS source
(source_id,source_name,source_type,source_connection,database_name,schema_name,table_name,load_type,watermark_column,watermark_type,business_key,partition_columns,target_layer,target_table,dq_profile,batch_group,max_parallelism)
ON target.source_id = source.source_id
WHEN MATCHED THEN UPDATE SET
    source_name=source.source_name, source_type=source.source_type, source_connection=source.source_connection,
    database_name=source.database_name, schema_name=source.schema_name, table_name=source.table_name,
    load_type=source.load_type, watermark_column=source.watermark_column, watermark_type=source.watermark_type,
    business_key=source.business_key, partition_columns=source.partition_columns, target_layer=source.target_layer,
    target_table=source.target_table, dq_profile=source.dq_profile, batch_group=source.batch_group,
    max_parallelism=source.max_parallelism, is_enabled=1, updated_at=SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT
(source_id,source_name,source_type,source_connection,database_name,schema_name,table_name,load_type,
 watermark_column,watermark_type,business_key,partition_columns,target_layer,target_table,dq_profile,
 batch_group,max_parallelism,is_enabled)
VALUES
(source_id,source_name,source_type,source_connection,database_name,schema_name,table_name,load_type,
 watermark_column,watermark_type,business_key,partition_columns,target_layer,target_table,dq_profile,
 batch_group,max_parallelism,1);
