# Databricks notebook source
#
# Silver processing: validate, standardize, deduplicate, and calculate change hashes.

from pyspark.sql import Window, functions as F
from pyspark.sql.types import StringType

try:
    dbutils.widgets.text("bronzePath", "", "Bronze Delta path")
    dbutils.widgets.text("silverPath", "abfss://lake@adlslake05dev.dfs.core.windows.net/silver/customer", "Silver path")
except NameError:
    dbutils = None

TRACKED_COLUMNS = ["customer_name", "email", "city", "state", "customer_segment"]


def validate_customer_schema(df):
    required = ["customer_id", "customer_name", "email", "city", "state",
                "customer_segment", "effective_date", "last_modified", "is_deleted"]
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required customer columns: {missing}")


def latest_source_row(df):
    """Deduplicate by customer and effective date, keeping the latest modification."""
    rank_window = Window.partitionBy("customer_id", "effective_date").orderBy(F.desc("last_modified"))
    return (df.withColumn("_source_rank", F.row_number().over(rank_window))
              .filter(F.col("_source_rank") == 1)
              .drop("_source_rank"))


def add_attribute_hash(df):
    """Create a canonical hash from all SCD-tracked customer attributes."""
    canonical = F.concat_ws("|", *[F.coalesce(F.lower(F.trim(F.col(column))), F.lit(""))
                                  for column in TRACKED_COLUMNS])
    return df.withColumn("attribute_hash", F.sha2(canonical, 256))


def write_silver(df, silver_path):
    """Append validated Silver records and partition by effective date if configured."""
    (df.write.format("delta")
       .mode("append")
       .option("mergeSchema", "true")
       .save(silver_path))
