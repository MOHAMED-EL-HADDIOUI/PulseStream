-- stg_transactions: light cleansing over iceberg.silver.transactions.
-- Null-safe casts plus a defensive dedup guard (keep newest event_time row
-- per transaction_id).

WITH dedup_guard AS (
    SELECT
        transaction_id,
        customer_id,
        amount,
        currency,
        status,
        payment_method,
        country,
        event_time,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id
            ORDER BY event_time DESC NULLS LAST
        ) AS _rn
    FROM {{ source('silver', 'transactions') }}
)

SELECT
    transaction_id,
    COALESCE(customer_id, 'unknown') AS customer_id,
    CAST(COALESCE(amount, 0.0) AS DOUBLE) AS amount,
    COALESCE(currency, 'USD') AS currency,
    COALESCE(status, 'unknown') AS status,
    COALESCE(payment_method, 'unknown') AS payment_method,
    COALESCE(country, 'XX') AS country,
    event_time
FROM dedup_guard
WHERE _rn = 1
