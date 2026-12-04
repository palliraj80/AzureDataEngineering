# Databricks notebook source
#
# Databricks-specific Silver validation entry point.

from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

try:
    dbutils.widgets.text("silverTable", "", "Silver table")
    dbutils.widgets.text("batchId", "", "Batch ID")
except NameError:
    dbutils = None


def validate_and_clean(bronze_df, required_columns, duplicate_columns, null_columns):
    # Fail schema validation early so bad source structures do not silently shift mappings.
    missing = set(required_columns) - set(bronze_df.columns)
    if missing:
        raise AnalysisException(f"Missing required columns: {sorted(missing)}")

    validated = bronze_df.dropDuplicates(duplicate_columns)
    for column in null_columns:
        validated = validated.filter(F.col(column).isNotNull())
    return validated


def write_silver(df, silver_path):
    # Production deployments should use partition overwrite or MERGE against a
    # managed Delta table instead of blind overwrite.
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(silver_path)
