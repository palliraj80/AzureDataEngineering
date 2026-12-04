/* Verify exactly one current version per non-deleted customer. */
SELECT customer_id, COUNT(*) AS current_versions
FROM dbo.dim_customer_scd2
WHERE is_current = 1 AND is_deleted = 0
GROUP BY customer_id
HAVING COUNT(*) <> 1;

/* Verify no overlapping effective periods for the same customer. */
WITH ordered_versions AS (
    SELECT customer_id, effective_start_date, effective_end_date,
           LAG(effective_end_date) OVER (
               PARTITION BY customer_id ORDER BY effective_start_date
           ) AS previous_end
    FROM dbo.dim_customer_scd2
)
SELECT *
FROM ordered_versions
WHERE previous_end >= effective_start_date;

/* Verify deleted customers do not have active versions. */
SELECT customer_id, COUNT(*) AS current_deleted_versions
FROM dbo.dim_customer_scd2
WHERE is_deleted = 1 AND is_current = 1
GROUP BY customer_id;

/* Verify natural SCD version uniqueness. */
SELECT customer_id, effective_start_date, attribute_hash, COUNT(*) AS row_count
FROM dbo.dim_customer_scd2
GROUP BY customer_id, effective_start_date, attribute_hash
HAVING COUNT(*) > 1;

/* Verify all active versions use the configured open-ended date. */
SELECT customer_id, customer_key, effective_start_date
FROM dbo.dim_customer_scd2
WHERE is_current = 1 AND effective_end_date <> '9999-12-31';

/* Review one customer history from oldest to newest. */
SELECT customer_key, customer_id, customer_name, email, city, state,
       customer_segment, effective_start_date, effective_end_date,
       is_current, is_deleted, attribute_hash
FROM dbo.dim_customer_scd2
WHERE customer_id = '1001'
ORDER BY effective_start_date;
