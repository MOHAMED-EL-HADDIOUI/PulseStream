-- stg_enriched_events: light cleansing over iceberg.silver.enriched_events.
-- Null-safe casts plus a defensive dedup guard (keep newest ingested row
-- per event_id) so downstream gold models never see duplicates.

WITH dedup_guard AS (
    SELECT
        event_id,
        event_type,
        device_id,
        region,
        device_type,
        firmware_version,
        event_time,
        temperature,
        humidity,
        vibration,
        pressure,
        status,
        ingested_at,
        enriched_at,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY ingested_at DESC NULLS LAST
        ) AS _rn
    FROM {{ source('silver', 'enriched_events') }}
)

SELECT
    event_id,
    COALESCE(event_type, 'unknown') AS event_type,
    COALESCE(device_id, 'unknown') AS device_id,
    COALESCE(region, 'UNKNOWN') AS region,
    device_type,
    firmware_version,
    event_time,
    CAST(temperature AS DOUBLE) AS temperature,
    CAST(humidity AS DOUBLE) AS humidity,
    CAST(vibration AS DOUBLE) AS vibration,
    CAST(pressure AS DOUBLE) AS pressure,
    status,
    ingested_at,
    enriched_at
FROM dedup_guard
WHERE _rn = 1
