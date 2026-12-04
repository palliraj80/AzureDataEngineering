# Databricks notebook source
#
# Demonstrates Gold fact and dimension processing from validated Silver Delta tables.

from pyspark.sql import functions as F

try:
    dbutils.widgets.text("batchId", "", "Batch ID")
except NameError:
    dbutils = None


def build_gold_dimension(customer_df):
    """Conform a customer dimension and retain a current surrogate key input shape."""
    return (customer_df
            .withColumn("customer_name", F.trim(F.col("CustomerName")))
            .withColumn("email", F.lower(F.trim(F.col("Email"))))
            .select(
                F.col("CustomerId").cast("int").alias("customer_id"),
                "customer_name", "email",
                F.col("RegionCode").alias("region_code"),
                F.col("UpdatedAt").alias("effective_from")
            ))


def build_gold_fact(order_df, customer_df):
    """Create a reporting fact and join it to the conformed customer dimension."""
    return (order_df
            .join(customer_df.select("customer_id"),
                  order_df.CustomerId == customer_df.customer_id, "left")
            .select(
                F.col("OrderId").cast("long").alias("order_id"),
                F.col("customer_id").cast("long"),
                F.col("OrderDate").cast("timestamp").alias("order_date"),
                F.col("TotalAmount").cast("decimal(18,2)").alias("order_amount")
            ))
