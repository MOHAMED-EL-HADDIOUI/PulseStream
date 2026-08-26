-- gold.daily_revenue: daily revenue rollups per country from transactions.
-- Columns per docs/DATA_CONTRACTS.md section 5:
--   day, region(country), revenue, completed_transactions,
--   failed_transactions, fraud_suspects
-- fraud_suspects: FRAUD_SUSPECT alerts whose entity_id (customer)
-- transacted in that country on that day (joined via stg_transactions);
-- 0 when no suspects are present.

{{ config(materialized='table') }}

WITH revenue AS (
    SELECT
        CAST(DATE_TRUNC('day', event_time) AS DATE) AS day,
        country,
        SUM(CASE WHEN status = 'completed' THEN amount ELSE 0.0 END) AS revenue,
        SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_transactions,
        SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_transactions
    FROM {{ ref('stg_transactions') }}
    WHERE event_time IS NOT NULL
    GROUP BY
        CAST(DATE_TRUNC('day', event_time) AS DATE),
        country
),

fraud AS (
    SELECT
        CAST(DATE_TRUNC('day', a.event_time) AS DATE) AS day,
        a.entity_id AS customer_id
    FROM {{ source('public', 'anomaly_incidents') }} a
    WHERE a.anomaly_type = 'FRAUD_SUSPECT'
      AND a.event_time IS NOT NULL
),

fraud_by_country AS (
    SELECT
        f.day,
        t.country,
        COUNT(DISTINCT f.customer_id) AS fraud_suspects
    FROM fraud f
    INNER JOIN {{ ref('stg_transactions') }} t
        ON t.customer_id = f.customer_id
       AND CAST(DATE_TRUNC('day', t.event_time) AS DATE) = f.day
    GROUP BY
        f.day,
        t.country
)

SELECT
    r.day,
    r.country,
    r.revenue,
    r.completed_transactions,
    r.failed_transactions,
    COALESCE(f.fraud_suspects, 0) AS fraud_suspects
FROM revenue r
LEFT JOIN fraud_by_country f
    ON r.country = f.country
   AND r.day = f.day
