# Databricks notebook source
#
# Databricks-specific Bronze ingestion entry point.
# Source metadata and batch ID are passed as widgets by ADF.

from pyspark.sql import functions as F

try:
    dbutils.widgets.text("sourceMetadata", "{}", "Source metadata")
    dbutils.widgets.text("batchId", "", "Batch ID")
    dbutils.widgets.text("loadType", "full", "Load type")
    dbutils.widgets.text("environment", "dev", "Environment")
except NameError:
    dbutils = None

# The source query and destination are resolved from sourceMetadata by ADF.
# Use Delta append for incremental loads and atomic replace for full loads.
# Bronze technical columns provide execution traceability.


def add_bronze_columns(df, batch_id):
    return (df
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_system", F.lit("sql_server")))


def write_bronze(df, bronze_path, load_type):
    writer = df.write.format("delta").mode("append" if load_type == "incremental" else "overwrite")
    writer.save(bronze_path)
