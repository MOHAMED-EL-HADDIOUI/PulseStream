-- gold.device_metrics_hourly: hourly per-device sensor rollups.
-- Columns per docs/DATA_CONTRACTS.md section 5:
--   window_start, device_id, region, avg_temperature, max_temperature,
--   avg_vibration, event_count, error_count

{{ config(materialized='table') }}

SELECT
    DATE_TRUNC('hour', event_time) AS window_start,
    device_id,
    region,
    AVG(temperature) AS avg_temperature,
    MAX(temperature) AS max_temperature,
    AVG(vibration) AS avg_vibration,
    COUNT(*) AS event_count,
    SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS error_count
FROM {{ ref('stg_enriched_events') }}
WHERE event_time IS NOT NULL
GROUP BY
    DATE_TRUNC('hour', event_time),
    device_id,
    region
