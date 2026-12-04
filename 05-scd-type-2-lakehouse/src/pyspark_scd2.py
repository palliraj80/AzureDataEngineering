"""PySpark adapter for the local SCD Type 2 reconciliation algorithm."""

from typing import Iterable

from scd_type_2 import apply_scd_type_2


def reconstruct_in_spark(existing_df, incoming_df, tracked_attributes=None,
                         batch_id="batch-local-001", salt="customer-scd2"):
    """Rebuild affected customer timelines and return an in-memory Spark DataFrame."""
    spark = incoming_df.sparkSession
    incoming = [row.asDict(recursive=True) for row in incoming_df.collect()]
    affected_ids = {str(row["customer_id"]) for row in incoming
                    if row.get("customer_id") is not None}

    if existing_df is not None:
        existing = [row.asDict(recursive=True) for row in existing_df.collect()
                    if str(row["customer_id"]) in affected_ids]
    else:
        existing = []

    result = apply_scd_type_2(
        existing, incoming,
        tracked_attributes=tracked_attributes,
        batch_id=batch_id,
        salt=salt,
    )

    if not result:
        return spark.createDataFrame([], existing_df.schema if existing_df is not None else incoming_df.schema)
    return spark.createDataFrame(result)


def merge_reconstructed_versions(spark, gold_path: str, reconstructed_df,
                                 batch_id: str) -> None:
    """Replace affected customer timelines in a Delta Gold table atomically."""
    if not spark.catalog._jcatalog.tableExists(gold_path):
        (reconstructed_df.write.format("delta")
         .mode("overwrite")
         .option("overwriteSchema", "true")
         .save(gold_path))
        return

    reconstructed_df.createOrReplaceTempView("incoming_scd_versions")
    spark.sql(f"""
        MERGE INTO delta.`{gold_path}` AS target
        USING incoming_scd_versions AS source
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

    affected_ids = [row.customer_id for row in reconstructed_df.select("customer_id").distinct().collect()]
    spark.sql("CREATE OR REPLACE TEMP VIEW affected_scd_ids (customer_id) AS " +
              "SELECT * FROM VALUES " + ",".join("('" + str(value).replace("'", "''") + "')" for value in affected_ids))
    spark.sql(f"""
        DELETE FROM delta.`{gold_path}` AS target
        WHERE target.customer_id IN (SELECT customer_id FROM affected_scd_ids)
          AND NOT EXISTS (
              SELECT 1 FROM incoming_scd_versions AS source
              WHERE source.customer_id = target.customer_id
                AND source.effective_start_date = target.effective_start_date
                AND source.attribute_hash = target.attribute_hash
          )
    """)
