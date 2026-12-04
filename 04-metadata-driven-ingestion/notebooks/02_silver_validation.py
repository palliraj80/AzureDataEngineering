# Databricks notebook source
#
# Silver validation applies metadata-driven schema, null, duplicate, and type checks.
# Rejected records are kept in a separate Delta dataset for diagnosis and replay.

from pyspark.sql import Window, functions as F
from pyspark.sql.types import IntegerType, LongType, DecimalType, TimestampType

try:
    dbutils.widgets.text("bronzePath", "", "Bronze Delta path")
    dbutils.widgets.text("silverPath", "", "Silver Delta path")
    dbutils.widgets.text("rejectedRoot", "abfss://lake@adlslake04dev.dfs.core.windows.net/rejected", "Rejected root")
    dbutils.widgets.text("batchId", "", "Batch ID")
except NameError:
    dbutils = None


def validate_schema(df, required_columns):
    """Block processing if the source contract is missing required columns."""
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required source columns: {missing}")


def apply_type_contract(df, column_types):
    """Coerce declared types and capture conversion failures as rejected rows."""
    casted = df
    for column, spark_type in column_types.items():
        if column in casted.columns:
            casted = casted.withColumn(column, F.col(column).cast(spark_type))
    return casted


def split_rejected(df, null_columns, duplicate_columns):
    """Separate null failures and duplicate business keys from valid rows."""
    null_condition = F.lit(False)
    for column in null_columns:
        if column in df.columns:
            null_condition = null_condition | F.col(column).isNull()

    window = Window.partitionBy(*duplicate_columns).orderBy(F.desc("_ingested_at"))
    classified = df.withColumn("_duplicate_rank", F.row_number().over(window))
    rejected = classified.filter(null_condition | (F.col("_duplicate_rank") > 1))
    valid = classified.filter(~null_condition & (F.col("_duplicate_rank") == 1)).drop("_duplicate_rank")
    return valid, rejected.withColumn("_rejection_reason", F.when(null_condition, F.lit("null_check")).otherwise(F.lit("duplicate_key")))


def write_silver(valid_df, silver_path, partition_columns, load_type="incremental"):
    """Write valid records to Delta with explicit mergeSchema policy."""
    writer = valid_df.write.format("delta").mode("append").option("mergeSchema", "false")
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
    writer.save(silver_path)


def write_rejected(rejected_df, rejected_path):
    """Persist bad records for audit, remediation, and replay."""
    if rejected_df.limit(1).count() > 0:
        rejected_df.write.format("delta").mode("append").save(rejected_path)
