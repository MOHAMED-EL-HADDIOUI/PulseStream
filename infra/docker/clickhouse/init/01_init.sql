-- ====================================================================
-- PulseStream ClickHouse schema (profile: core).
-- Executed once on first container start via /docker-entrypoint-initdb.d.
-- Contract: docs/DATA_CONTRACTS.md section 6 — keep the two in sync.
-- Insertion path: api/sink_service.py (HTTP, port 8123, JSONEachRow) and
-- spark/streaming_transactions.py (anomalies lane).
--
-- IDEMPOTENCY: all three tables are ReplacingMergeTree keyed on their
-- natural idempotency key, so at-least-once replays (crash between insert
-- and Kafka commit) collapse to one row per key. Readers that require an
-- exact snapshot must SELECT ... FINAL (the API endpoints do). NOTE: this
-- schema applies on FIRST volume init; for existing stacks run
-- `make down && docker volume rm <ch-data-volume> && make up-core`.
-- ====================================================================

CREATE DATABASE IF NOT EXISTS pulsestream;

CREATE TABLE IF NOT EXISTS pulsestream.metrics_realtime (
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    window_size  LowCardinality(String),
    device_id    Nullable(String),
    region       LowCardinality(String),
    metric_name  LowCardinality(String),
    metric_value Float64,
    event_count  UInt64,
    late_events  UInt64,
    computed_at  DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(computed_at) PARTITION BY toYYYYMM(window_start)
  -- One row per (window, device, metric); replays overwrite via computed_at.
  ORDER BY (window_size, region, metric_name, window_start, window_end, device_id);

CREATE TABLE IF NOT EXISTS pulsestream.anomalies (
    alert_id     String,
    anomaly_type LowCardinality(String),
    severity     LowCardinality(String),
    entity_type  LowCardinality(String),
    entity_id    String,
    region       Nullable(String),
    score        Nullable(Float64),
    details      String,
    event_time   DateTime64(3, 'UTC'),
    detected_at  DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(detected_at) PARTITION BY toYYYYMM(detected_at)
  -- alert_id is globally unique (alr_<ulid> / txn-derived fraud ids).
  ORDER BY alert_id;

CREATE TABLE IF NOT EXISTS pulsestream.events_wide (     -- high-volume operational analytics
    event_id    String,
    device_id   String,
    region      LowCardinality(String),
    event_time  DateTime64(3, 'UTC'),
    temperature Nullable(Float64),
    vibration   Nullable(Float64),
    ingested_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(ingested_at) PARTITION BY toDate(event_time)
  -- event_id is globally unique (evt_<ulid>) per the Event contract.
  ORDER BY event_id;
