-- gold.anomaly_summary_daily: daily alert rollup from the federated
-- Postgres incident mirror (postgres.public.anomaly_incidents via Trino).
-- Columns per docs/DATA_CONTRACTS.md section 5:
--   day, anomaly_type, severity, region, alert_count, affected_entities

{{ config(materialized='table') }}

SELECT
    CAST(DATE_TRUNC('day', event_time) AS DATE) AS day,
    anomaly_type,
    severity,
    COALESCE(region, 'UNKNOWN') AS region,
    COUNT(*) AS alert_count,
    COUNT(DISTINCT entity_id) AS affected_entities
FROM {{ source('public', 'anomaly_incidents') }}
WHERE event_time IS NOT NULL
GROUP BY
    CAST(DATE_TRUNC('day', event_time) AS DATE),
    anomaly_type,
    severity,
    COALESCE(region, 'UNKNOWN')
