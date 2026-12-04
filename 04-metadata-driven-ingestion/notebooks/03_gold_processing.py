# Databricks notebook source
#
# Gold processing demonstrates conformed dimensions and reporting facts.
# Production keys may come from surrogate-key tables, but the merge pattern remains identical.

from pyspark.sql import functions as F

try:
    dbutils.widgets.text("goldRoot", "abfss://lake@adlslake04dev.dfs.core.windows.net/gold", "Gold root")
    dbutils.widgets.text("batchId", "", "Batch ID")
except NameError:
    dbutils = None


def build_gold_dimension(customer_df):
    """Clean and conform a customer dimension for Gold reporting."""
    return (customer_df
            .where(F.col("CustomerId").isNotNull())
            .withColumn("customer_name", F.trim(F.col("CustomerName")))
            .withColumn("email", F.lower(F.trim(F.col("Email"))))
            .select(
                F.col("CustomerId").cast("long").alias("customer_id"),
                F.col("customer_name"), F.col("email"),
                F.col("RegionCode").cast("string").alias("region_code"),
                F.col("UpdatedAt").cast("timestamp").alias("effective_from"),
                F.lit("sql_server.crm.customers").alias("source_name")))


def build_gold_fact(order_df, customer_df):
    """Join orders to customer keys and publish a reporting fact shape."""
    customer_keys = customer_df.select(
        F.col("CustomerId").cast("long").alias("customer_key"))
    return (order_df
            .join(customer_keys,
                  F.col("CustomerId") == F.col("customer_key"), "left")
            .select(
                F.col("OrderId").cast("long").alias("order_id"),
                F.col("customer_key").cast("long").alias("customer_key"),
                F.col("OrderDate").cast("timestamp").alias("order_date"),
                F.col("TotalAmount").cast("decimal(18,2)").alias("order_amount"),
                F.col("_batch_id").alias("source_batch_id")))


def merge_fact_delta(spark, fact_df, target_path, key_column="order_id"):
    """Idempotently MERGE a fact set into a Delta target.

    The caller must create the target table before first execution or run the
    bootstrap CREATE TABLE statement in the deployment pipeline.
    """
    fact_df.createOrReplaceTempView("incoming_fact")
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{target_path}` USING DELTA AS "
              "SELECT * FROM incoming_fact WHERE 1=0")
    spark.sql(f"""
        MERGE INTO delta.`{target_path}` AS target
        USING incoming_fact AS source
        ON target.{key_column} = source.{key_column}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def merge_dimension_delta(spark, dimension_df, target_path, key_column="customer_id"):
    """Idempotently MERGE a dimension set into a Delta target."""
    dimension_df.createOrReplaceTempView("incoming_dimension")
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{target_path}` USING DELTA AS "
              "SELECT * FROM incoming_dimension WHERE 1=0")
    spark.sql(f"""
        MERGE INTO delta.`{target_path}` AS target
        USING incoming_dimension AS source
        ON target.{key_column} = source.{key_column}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
