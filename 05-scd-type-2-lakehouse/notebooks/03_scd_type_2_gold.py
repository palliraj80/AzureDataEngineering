# Databricks notebook source
#
# Gold SCD Type 2 customer dimension processing.

from pyspark.sql import Window, functions as F

try:
    dbutils.widgets.text("silverPath", "abfss://lake@adlslake05dev.dfs.core.windows.net/silver/customer", "Silver path")
    dbutils.widgets.text("goldPath", "abfss://lake@adlslake05dev.dfs.core.windows.net/gold/dim_customer", "Gold path")
    dbutils.widgets.text("batchId", "batch-local-001", "Batch ID")
except NameError:
    dbutils = None

TRACKED_COLUMNS = ["customer_name", "email", "city", "state", "customer_segment"]


def build_source_changes(silver_df):
    """Deduplicate and sort source changes before timeline reconstruction."""
    duplicate_window = Window.partitionBy("customer_id", "effective_date").orderBy(F.desc("last_modified"))
    return (silver_df.withColumn("_source_rank", F.row_number().over(duplicate_window))
                     .filter(F.col("_source_rank") == 1)
                     .drop("_source_rank")
                     .orderBy("customer_id", "effective_date", "last_modified"))


def reconstruct_scd_versions(source_changes, existing_dimension=None,
                             default_end="9999-12-31", batch_id="batch-local-001"):
    """Rebuild timelines for affected customers using the tested reconciliation core."""
    try:
        from src.scd_type_2 import apply_scd_type_2
    except ImportError:
        import sys
        sys.path.append("/Workspace/Repos")
        from scd_type_2 import apply_scd_type_2

    incoming = [row.asDict(recursive=True) for row in source_changes.collect()]
    affected = {str(row["customer_id"]) for row in incoming}
    existing = [] if existing_dimension is None else [
        row.asDict(recursive=True) for row in existing_dimension.collect()
        if str(row["customer_id"]) in affected
    ]
    result = apply_scd_type_2(existing, incoming, tracked_attributes=TRACKED_COLUMNS,
                              batch_id=batch_id, default_end_date=default_end)
    spark = source_changes.sparkSession
    return spark.createDataFrame(result) if result else spark.createDataFrame([], source_changes.schema)


def write_gold_versions(spark, gold_path, reconstructed_df):
    """MERGE reconstructed affected timelines into the Gold Delta table."""
    reconstructed_df.createOrReplaceTempView("incoming_customer_versions")
    spark.sql(f"""
        MERGE INTO delta.`{gold_path}` AS target
        USING incoming_customer_versions AS source
        ON target.customer_id = source.customer_id
           AND target.effective_start_date = source.effective_start_date
           AND target.attribute_hash = source.attribute_hash
        WHEN MATCHED THEN UPDATE SET
            target.effective_end_date = source.effective_end_date,
            target.is_current = source.is_current,
            target.is_deleted = source.is_deleted,
            target.customer_name = source.customer_name,
            target.email = source.email,
            target.city = source.city,
            target.state = source.state,
            target.customer_segment = source.customer_segment,
            target.last_modified = source.last_modified,
            target.source_batch_id = source.source_batch_id
        WHEN NOT MATCHED THEN INSERT *
    """)


if 'dbutils' in globals() and dbutils is not None:
    silver_path = dbutils.widgets.get("silverPath")
    gold_path = dbutils.widgets.get("goldPath")
    batch_id = dbutils.widgets.get("batchId")

    incoming = build_source_changes(spark.read.format("delta").load(silver_path))
    incoming = incoming.filter(F.col("source_batch_id") == batch_id)

    try:
        existing = spark.read.format("delta").load(gold_path)
    except Exception:
        existing = None

    reconstructed = reconstruct_scd_versions(incoming, existing, batch_id=batch_id)
    if existing is None:
        reconstructed.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_path)
    else:
        write_gold_versions(spark, gold_path, reconstructed)
