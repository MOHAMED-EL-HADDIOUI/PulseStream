-- gold.region_metrics_hourly: hourly per-region rollups with a federated
-- anomaly count (postgres.public.anomaly_incidents via Trino federation).
-- Columns per docs/DATA_CONTRACTS.md section 5:
--   window_start, region, avg_temperature, event_count, active_devices,
--   anomaly_count

{{ config(materialized='table') }}

WITH hourly AS (
    SELECT
        DATE_TRUNC('hour', event_time) AS window_start,
        region,
        AVG(temperature) AS avg_temperature,
        COUNT(*) AS event_count,
        COUNT(DISTINCT device_id) AS active_devices
    FROM {{ ref('stg_enriched_events') }}
    WHERE event_time IS NOT NULL
    GROUP BY
        DATE_TRUNC('hour', event_time),
        region
),

anomalies AS (
    SELECT
        DATE_TRUNC('hour', event_time) AS window_start,
        region,
        COUNT(*) AS anomaly_count
    FROM {{ source('public', 'anomaly_incidents') }}
    WHERE region IS NOT NULL
      AND event_time IS NOT NULL
    GROUP BY
        DATE_TRUNC('hour', event_time),
        region
)

SELECT
    h.window_start,
    h.region,
    h.avg_temperature,
    h.event_count,
    h.active_devices,
    COALESCE(a.anomaly_count, 0) AS anomaly_count
FROM hourly h
LEFT JOIN anomalies a
    ON h.region = a.region
   AND h.window_start = a.window_start
