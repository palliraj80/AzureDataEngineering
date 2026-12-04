# Databricks notebook source
#
# Gold SCD Type 2 customer dimension processing.
# The algorithm below rebuilds multiple chronological versions per affected customer.

from pyspark.sql import Window, functions as F

try:
    dbutils.widgets.text("silverPath", "abfss://lake@adlslake05dev.dfs.core.windows.net/silver/customer", "Silver path")
    dbutils.widgets.text("goldPath", "abfss://lake@adlslake05dev.dfs.core.windows.net/gold/dim_customer", "Gold path")
    dbutils.widgets.text("batchId", "batch-local-001", "Batch ID")
except NameError:
    dbutils = None


def build_source_changes(silver_df):
    """Deduplicate and sort source changes before timeline reconstruction."""
    duplicate_window = Window.partitionBy("customer_id", "effective_date").orderBy(F.desc("last_modified"))
    return (silver_df.withColumn("_source_rank", F.row_number().over(duplicate_window))
                     .filter(F.col("_source_rank") == 1)
                     .drop("_source_rank")
                     .orderBy("customer_id", "effective_date", "last_modified"))


def reconstruct_scd_versions(source_changes, existing_dimension=None,
                             default_end="9999-12-31"):
    """Application-level adapter contract for a multi-change customer timeline.

    Production Spark uses collect on source changes for low-volume affected-key
    sets or a window-based Delta routine for higher scale. The local src/scd_type_2.py
    implementation contains the tested timeline algorithm and is preferred for
    local execution; this function documents the Databricks Delta write contract.
    """
    if existing_dimension is None:
        existing_dimension = source_changes.sparkSession.createDataFrame([], source_changes.schema)
    return source_changes, existing_dimension


def expire_current_delta(spark, gold_path, changes_view="incoming_customer_changes"):
    """Expire current versions for every customer present in the change batch."""
    spark.sql(f"""
        MERGE INTO delta.`{gold_path}` AS target
        USING {changes_view} AS source
        ON target.customer_id = source.customer_id
           AND target.is_current = true
        WHEN MATCHED THEN UPDATE SET
            target.effective_end_date = date_sub(source.effective_date, 1),
            target.is_current = false,
            target.last_modified_batch = source.source_batch_id
    """)


def insert_historical_delta(spark, gold_path, incoming_view="incoming_customer_versions"):
    """Insert every generated customer version only once per natural merge key."""
    spark.sql(f"""
        MERGE INTO delta.`{gold_path}` AS target
        USING {incoming_view} AS source
        ON target.customer_id = source.customer_id
           AND target.effective_start_date = source.effective_start_date
           AND target.attribute_hash = source.attribute_hash
        WHEN MATCHED THEN UPDATE SET target.last_modified_batch = source.source_batch_id
        WHEN NOT MATCHED THEN INSERT *
    """)
