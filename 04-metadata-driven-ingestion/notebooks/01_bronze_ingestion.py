# Databricks notebook source
#
# Bronze ingestion receives metadata and execution parameters from ADF.
# Bronze preserves source-shaped data for replay and auditability.

import json
from pyspark.sql import functions as F

try:
    dbutils.widgets.text("sourceMetadata", "{}", "Source metadata")
    dbutils.widgets.text("batchId", "", "Batch ID")
    dbutils.widgets.text("loadType", "full", "Load type")
    dbutils.widgets.text("bronzeRoot", "abfss://lake@adlslake04dev.dfs.core.windows.net/bronze", "Bronze root")
except NameError:
    dbutils = None


def _widget(name, default):
    if dbutils is not None:
        return dbutils.widgets.get(name)
    return default


def add_bronze_columns(df, batch_id, source_name):
    """Add traceable technical columns without changing business columns."""
    return (df
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_system", F.lit("sql_server"))
            .withColumn("_source_name", F.lit(source_name)))


def write_bronze(df, bronze_path, load_type):
    """Append incremental windows; replace a full snapshot atomically."""
    writer = (df.write.format("delta")
              .option("mergeSchema", "false")
              .option("overwriteSchema", "false")
              .mode("append" if load_type == "incremental" else "overwrite"))
    writer.save(bronze_path)


def optimize_bronze(bronze_path, partition_columns):
    """Compact Bronze files where metadata has requested partitioning."""
    spark.sql(f"OPTIMIZE delta.`{bronze_path}`" +
              (f" ZORDER BY ({', '.join(partition_columns)})" if partition_columns else ""))


source_metadata = json.loads(_widget("sourceMetadata", "{}"))
batch_id = _widget("batchId", "local-batch")
load_type = _widget("loadType", "full")
bronze_root = _widget("bronzeRoot", "abfss://lake@adlslake04dev.dfs.core.windows.net/bronze")

source_name = source_metadata.get("source_name", "unknown_source")
bronze_path = f"{bronze_root}/{source_name}/batch_id={batch_id}"

# In production this DataFrame is supplied by an ADF Copy/SQL connector or JDBC read.
# The notebook contract is intentionally reusable: one source-shaped DataFrame,
# metadata-derived destination, and a deterministic load mode.
if source_metadata:
    display_html = globals().get("display")
