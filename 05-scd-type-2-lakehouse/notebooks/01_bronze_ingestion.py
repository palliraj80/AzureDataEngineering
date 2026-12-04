# Databricks notebook source
#
# Bronze ingestion: retain source-shaped customer records and technical trace columns.
# ADF passes the source batch ID and Bronze path to this notebook.

import json
from pyspark.sql import functions as F

try:
    dbutils.widgets.text("batchId", "batch-local-001", "Source batch ID")
    dbutils.widgets.text("sourcePath", "", "Source CSV or JSON path")
    dbutils.widgets.text("bronzePath", "abfss://lake@adlslake05dev.dfs.core.windows.net/bronze/customer", "Bronze path")
except NameError:
    dbutils = None


def widget(name, default):
    return dbutils.widgets.get(name) if dbutils is not None else default


def ingest_customer_bronze(source_df, batch_id):
    """Add batch metadata while preserving original customer attributes."""
    return (source_df
            .withColumn("customer_id", F.col("customer_id").cast("string"))
            .withColumn("effective_date", F.to_date("effective_date"))
            .withColumn("last_modified", F.to_timestamp("last_modified"))
            .withColumn("is_deleted", F.lower(F.col("is_deleted").cast("string")).isin("true", "1", "yes", "y"))
            .withColumn("source_batch_id", F.lit(batch_id))
            .withColumn("source_ingested_at", F.current_timestamp()))


def write_bronze(df, bronze_path, batch_id):
    """Append immutable source rows for replay and point-in-time troubleshooting."""
    destination = f"{bronze_path.rstrip('/')}/batch_id={batch_id}"
    (df.write.format("delta")
       .mode("append")
       .option("mergeSchema", "false")
       .save(destination))
    return destination


# ADF calls this notebook after setting sourcePath and batchId.
if 'dbutils' in globals() and dbutils is not None:
    source_path = widget("sourcePath", "")
    bronze_path = widget("bronzePath", "abfss://lake@adlslake05dev.dfs.core.windows.net/bronze/customer")
    batch_id = widget("batchId", "batch-local-001")

    if source_path:
        if source_path.lower().endswith(".csv"):
            source_df = spark.read.option("header", "true").option("inferSchema", "true").csv(source_path)
        else:
            source_df = spark.read.option("multiLine", "true").json(source_path)
        bronze_df = ingest_customer_bronze(source_df, batch_id)
        write_bronze(bronze_df, bronze_path, batch_id)
