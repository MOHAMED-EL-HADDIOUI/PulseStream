# PulseStream — Data Contracts

This document is the **single source of truth** for every integration surface:
topics, schemas, database DDL, ports, environment variables, REST endpoints and
inter-service conventions. Modules MUST code against these contracts; changes
here must be propagated to `contracts/`, compose files and docs in the same PR.

---

## 1. Conventions

| Concern | Convention |
|---|---|
| IDs | ULID with prefix: `evt_`, `txn_`, `log_`, `alr_`, `dlq_` (`shared/ulid.py`) |
| Timestamps in Kafka payloads | epoch **milliseconds** UTC (`long`, Avro `timestamp-millis`) |
| Timestamps in DBs | `timestamptz` (Postgres), `DateTime64(3, 'UTC')` (ClickHouse) |
| Kafka key | entity id (`device_id` / `customer_id` / `service`) to preserve per-entity ordering |
| Avro wire format | Confluent framing: magic byte `0x00` + big-endian schema id + Avro binary |
| Schema subjects | `<topic>-value` (topic-name strategy), e.g. `raw.events-value` |
| Compatibility mode | `BACKWARD` on all subjects (consumers with new schema read old data) |
| DLQ envelope | `DeadLetterRecord` Avro record on `dead-letter.events` |
| Config | env vars only; names fixed in `.env.example`; `shared/config.Settings` reads them |
| Metrics | Prometheus exposition via `shared/metrics.py` on each service's metrics port |

---

## 2. Kafka topics (mirror of `contracts/topics.yaml`)

| Topic | Partitions | Key | Schema / subject | Producer | Consumers |
|---|---|---|---|---|---|
| `raw.events` | 12 | device_id | Event (v1→v2) / `raw.events-value` | sensor producer | flink-validate |
| `raw.transactions` | 6 | customer_id | Transaction / `raw.transactions-value` | transaction producer | flink-validate |
| `raw.transactions.spark` | 6 | customer_id | JSON (same shape as Transaction) | transaction producer (mirror) | spark-streaming |
| `raw.logs` | 6 | service | LogEntry / `raw.logs-value` | log producer | flink-validate |
| `validated.events` | 12 | device_id | Event / `validated.events-value` | flink-validate | flink-enrich, flink-cep, flink-sink |
| `enriched.events` | 12 | device_id | EnrichedEvent / `enriched.events-value` | flink-enrich | flink-aggregate, flink-cep, flink-sink, feature-extractor |
| `metrics.realtime` | 6 | window_key | WindowMetric / `metrics.realtime-value` | flink-aggregate | ops-api-sink→ClickHouse, quality |
| `metrics.realtime.spark` | 3 | window_key | JSON | spark-streaming | benchmark comparison |
| `alerts.anomalies` | 3 | entity_id | AnomalyAlert / `alerts.anomalies-value` | flink-cep, ml-scorer | alerts-api-sink→ClickHouse+Postgres, dashboard |
| `dead-letter.events` | 3 | — | DeadLetterRecord / `dead-letter.events-value` | flink-validate, quality, api sink (undecodable input) | dlq-sink→Postgres, api (DLQ endpoint), airflow reprocess |

Sink-service consumer groups: `ops-api-sink` (metrics.realtime),
`alerts-api-sink` (alerts.anomalies), `events-api-sink` (enriched.events),
`dlq-sink` (dead-letter.events).

Retension: raw 7d, processed 3d, metrics 7d, alerts 30d, DLQ 14d (see `contracts/topics.yaml`).

### DLQ failure reasons (enumerated)

Emitted today: `MISSING_REQUIRED_FIELD`, `OUT_OF_RANGE`, `FUTURE_TIMESTAMP`,
`DUPLICATE_EVENT`, `SCHEMA_DESERIALIZATION_ERROR` (flink-validate **and** the
api sink for undecodable records), `MALFORMED_PAYLOAD`,
`SCHEMA_VIOLATION`, `SINK_WRITE_FAILED` (api sink quarantines a batch as
poison pills after 5 consecutive failed downstream writes).

Reserved / not yet emitted by any producer: `UNKNOWN_DEVICE` (enrichment
tolerates unknown devices by design), `NULL_RATE_EXCEEDED`,
`QUALITY_CHECK_FAILED` (quality writes to `quality_results`, not the DLQ).

`failure_stage`: `schema | quality | enrichment | sink`.

---

## 3. Avro schemas (contracts/schemas/)

Files: `Event-v1.avsc`, `Event-v2.avsc`, `Transaction-v1.avsc`, `LogEntry-v1.avsc`,
`EnrichedEvent-v1.avsc`, `WindowMetric-v1.avsc`, `AnomalyAlert-v1.avsc`,
`DeadLetterRecord-v1.avsc`.

Evolution rules (enforced by registry `BACKWARD` mode):

* v1 → v2 may only **add nullable fields with defaults** or remove fields that have defaults.
* Never rename or retype a field. Bump the version instead.
* `scripts/bootstrap_schemas.py` registers v1 for every subject, sets `BACKWARD`
  compatibility, then registers Event-v2 under `raw.events-value` to demonstrate
  the evolution path. Producers emit ~10% v2-shaped records after bootstrap.

### Event field notes

* `event_type`: `sensor_reading` (has temperature/humidity/vibration/pressure)
  or `device_status` (has `status` ok|warning|error).
* Plausible ranges: temperature −50..150 °C, humidity 0..100 %, vibration 0..50 mm/s,
  pressure 80..120 kPa. Quality rules reject outside ranges.

### AnomalyAlert.anomaly_type enumeration

Emitted: `SECURITY_ANOMALY` (CEP), `PREDICTED_EQUIPMENT_FAILURE` (CEP),
`ML_ANOMALY` (IsolationForest), `FRAUD_SUSPECT` (Spark).
Reserved, not yet emitted: `SENSOR_SPIKE`.

---

## 4. PostgreSQL DDL (owner: `scripts/seed_registry.py`)

Database `pulsestream`, user `pulse`/`pulse`. All DDL lives in the seed script;
compose mounts no SQL so there is exactly one owner.

```sql
-- Device registry (enrichment lookup + dim source)
CREATE TABLE IF NOT EXISTS dim_devices (
    device_id        TEXT PRIMARY KEY,          -- device_0001
    region           TEXT NOT NULL,             -- CASA-01, CASA-02, RBAT-01, TNGR-01, AGDR-01
    device_type      TEXT NOT NULL,             -- sensor | actuator | gateway
    firmware_version TEXT,
    installed_at     TIMESTAMPTZ,
    is_active        BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Quality results (one row per check execution per dataset)
CREATE TABLE IF NOT EXISTS quality_results (
    id            BIGSERIAL PRIMARY KEY,
    run_id        TEXT NOT NULL,                -- UUID per suite execution
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    dataset       TEXT NOT NULL,                -- iceberg:silver.enriched_events | kafka:raw.events | ...
    check_name    TEXT NOT NULL,                -- not_null_event_id, temperature_in_range, ...
    status        TEXT NOT NULL,                -- passed | warning | failed
    metric        DOUBLE PRECISION,             -- measured value (null_rate, dup_rate, ...)
    threshold     DOUBLE PRECISION,
    details       JSONB,
    UNIQUE (run_id, dataset, check_name)
);

CREATE TABLE IF NOT EXISTS quality_scores (     -- rollup per dataset
    dataset       TEXT PRIMARY KEY,
    score         DOUBLE PRECISION NOT NULL,    -- 0..1
    checks_total  INT NOT NULL,
    checks_passed INT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Anomaly/incident mirror for SQL queries + dashboard drilldowns
CREATE TABLE IF NOT EXISTS anomaly_incidents (
    alert_id      TEXT PRIMARY KEY,             -- alr_...
    anomaly_type  TEXT NOT NULL,
    severity      TEXT NOT NULL,
    entity_type   TEXT NOT NULL,
    entity_id     TEXT NOT NULL,
    region        TEXT,
    score         DOUBLE PRECISION,
    details       JSONB,
    event_time    TIMESTAMPTZ NOT NULL,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Lineage graph (node = URI, edge = derivation)
CREATE TABLE IF NOT EXISTS lineage_edges (
    upstream    TEXT NOT NULL,                  -- kafka:raw.events | iceberg:silver.enriched_events | dbt:gold.device_metrics_hourly
    downstream  TEXT NOT NULL,
    job         TEXT NOT NULL,                  -- flink-validate | dbt_run | spark-streaming ...
    kind        TEXT NOT NULL DEFAULT 'derives',-- derives | filters | aggregates | serves
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (upstream, downstream, job)
);
```

Lineage node URI scheme: `kafka:<topic>`, `iceberg:<schema>.<table>`, `postgres:<table>`,
`clickhouse:<db>.<table>`, `dbt:<model>`, `api:<path>`, `dashboard:<view>`, `ml:<model>`.

---

## 5. Iceberg tables (created by `scripts/bootstrap_iceberg.py` via Trino)

Catalog: Trino `iceberg` (JDBC catalog backed by Postgres). Warehouse: `s3://pulse-stream/warehouse` (MinIO).

### Bronze (append-only, partitioned by day, written by Flink sink)

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.bronze;

CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_events (
    event_id         VARCHAR,
    event_type       VARCHAR,
    device_id        VARCHAR,
    region           VARCHAR,              -- 'UNKNOWN' until enriched downstream
    event_time       TIMESTAMP(3),
    temperature      DOUBLE,
    humidity         DOUBLE,
    vibration        DOUBLE,
    pressure         DOUBLE,
    status           VARCHAR,
    firmware_version VARCHAR,
    battery_level    DOUBLE,
    ingested_at      TIMESTAMP(3),
    kafka_topic      VARCHAR,
    kafka_partition  INTEGER,
    kafka_offset     BIGINT
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);

CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_transactions (
    transaction_id VARCHAR, customer_id VARCHAR, amount DOUBLE, currency VARCHAR,
    status VARCHAR, payment_method VARCHAR, country VARCHAR,
    event_time TIMESTAMP(3), ingested_at TIMESTAMP(3)
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);

CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_logs (
    log_id VARCHAR, service VARCHAR, level VARCHAR, message VARCHAR,
    user_id VARCHAR, country VARCHAR, amount DOUBLE, latency_ms BIGINT,
    event_time TIMESTAMP(3), ingested_at TIMESTAMP(3)
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);
```

### Silver (deduplicated/enriched; MERGE-based upserts by Flink batch compaction job)

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.silver;

CREATE TABLE IF NOT EXISTS iceberg.silver.enriched_events (
    event_id         VARCHAR,
    event_type       VARCHAR,
    device_id        VARCHAR,
    region           VARCHAR,
    device_type      VARCHAR,
    firmware_version VARCHAR,
    event_time       TIMESTAMP(3),
    temperature      DOUBLE,
    humidity         DOUBLE,
    vibration        DOUBLE,
    pressure         DOUBLE,
    status           VARCHAR,
    ingested_at      TIMESTAMP(3),
    enriched_at      TIMESTAMP(3)
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);

CREATE TABLE IF NOT EXISTS iceberg.silver.transactions (
    transaction_id VARCHAR, customer_id VARCHAR, amount DOUBLE, currency VARCHAR,
    status VARCHAR, payment_method VARCHAR, country VARCHAR,
    event_time TIMESTAMP(3)
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);

CREATE TABLE IF NOT EXISTS iceberg.silver.logs (
    log_id VARCHAR, service VARCHAR, level VARCHAR, message VARCHAR,
    user_id VARCHAR, country VARCHAR, amount DOUBLE, latency_ms BIGINT,
    event_time TIMESTAMP(3)
) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)']);
```

### Gold (dbt-owned; created by dbt on first run)

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.gold;   -- dbt creates this

-- gold.device_metrics_hourly: window_start, device_id, region, avg_temperature,
--   max_temperature, avg_vibration, event_count, error_count
-- gold.region_metrics_hourly: window_start, region, avg_temperature,
--   event_count, active_devices, anomaly_count
-- gold.anomaly_summary_daily: day, anomaly_type, severity, region, alert_count,
--   affected_entities
-- gold.daily_revenue: day, region(country), revenue, completed_transactions,
--   failed_transactions, fraud_suspects
```

Time travel contract: every table is queryable with
`SELECT ... FOR VERSION AS OF <snapshot_id>` and `FOR TIMESTAMP AS OF TIMESTAMP '...'`.
`scripts/iceberg_maintenance.py` demonstrates snapshots + expiry + compaction.

---

## 6. ClickHouse DDL (owner: `infra/docker/clickhouse/init/01_init.sql`)

```sql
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
) ENGINE = MergeTree PARTITION BY toYYYYMM(window_start)
  ORDER BY (region, metric_name, window_start);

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
) ENGINE = MergeTree PARTITION BY toYYYYMM(detected_at)
  ORDER BY (anomaly_type, detected_at);

CREATE TABLE IF NOT EXISTS pulsestream.events_wide (     -- high-volume operational analytics
    event_id    String,
    device_id   String,
    region      LowCardinality(String),
    event_time  DateTime64(3, 'UTC'),
    temperature Nullable(Float64),
    vibration   Nullable(Float64),
    ingested_at DateTime64(3, 'UTC')
) ENGINE = MergeTree PARTITION BY toDate(event_time)
  ORDER BY (device_id, event_time);
```

Insertion path: `api/sink_service.py` consumes `metrics.realtime`,
`alerts.anomalies`, `enriched.events` and batch-inserts via HTTP (port 8123)
every 1s or 1k rows — this is the Kafka → ClickHouse → dashboard low-latency
lane. `events_wide` is an append-only MergeTree lane for high-volume device
analytics; a fourth sink thread consumes `dead-letter.events` into Postgres
`dlq_records` (section 4) and feeds the dashboard DLQ view.

---

## 7. Redis key contracts

| Key | Type | TTL | Written by | Read by |
|---|---|---|---|---|
| `rt:metric:{region}:{window_size}` | string(JSON list, last 60 windows) | 5 min | api sink | api `/metrics/realtime` |
| `rt:anomaly:{entity_id}` | string(JSON alert) | 1 h | api sink | api `/anomalies/live` |
| `feat:device:{device_id}` | hash (see §8) | 24 h | feature extractor | feature store, ml scorer |
| `chaos:last_scenario` | string(JSON) | none | chaos runner | api `/health` |

Note: flink-validate deduplicates in keyed Flink state only (10 min TTL); it
does not write Redis.

---

## 8. Feature Store contract (service: `feature-store`, port 8001)

Features computed by `models/feature_extractor.py` (subprocess of the api profile)
from the `enriched.events` topic; stored in Redis hash `feat:device:{device_id}`:

| Feature | Type | Meaning |
|---|---|---|
| `temp_mean_5m` | float | rolling mean temperature, 5 min window |
| `temp_std_5m` | float | rolling std dev |
| `temp_delta_5m` | float | last − first temperature in window |
| `vibration_mean_5m` | float | rolling mean vibration |
| `vibration_max_5m` | float | rolling max |
| `error_count_15m` | int | device_status=error events, 15 min |
| `event_count_5m` | int | events in window |
| `updated_at` | epoch ms | freshness marker |

HTTP API: `GET /features/device/{device_id}` → JSON of the hash;
`GET /health`. The ML scorer (`models/scoring_service.py`) reads features
from Redis directly for sub-millisecond lookups and publishes `ML_ANOMALY`
alerts to `alerts.anomalies` when `score > ML_ANOMALY_THRESHOLD` (0.75).

---

## 9. REST API contract (service: `api`, port 8002; FastAPI)

Auth: OAuth2 password flow → JWT (HS256, `API_JWT_SECRET`). All `/v1/*` routes
require `Authorization: Bearer <token>` except `/health`, `/docs`, `/openapi.json`,
`/auth/token`. Roles: `viewer`, `operator`, `admin` (JWT claim `role`).

| Method & path | Auth | Description |
|---|---|---|
| `POST /auth/token` | — | form-encoded username/password → `{access_token, token_type}` |
| `GET /health` | — | service + dependency health (kafka, postgres, clickhouse, redis) |
| `GET /v1/overview` | viewer | events/sec, active devices, open anomalies, quality score, kafka lag |
| `GET /v1/metrics/realtime?region=&window=5s` | viewer | last windows from Redis/ClickHouse |
| `GET /v1/metrics/device/{device_id}?window=5m` | viewer | per-device series |
| `GET /v1/anomalies?since=&type=&severity=&limit=` | viewer | from Postgres `anomaly_incidents` |
| `GET /v1/anomalies/live` | viewer | SSE/WebSocket-free live feed (Redis-pushed alerts) |
| `GET /v1/dlq?stage=&limit=` | operator | dead-letter records (ClickHouse/Postgres mirror) |
| `POST /v1/dlq/{dlq_id}/reprocess` | admin | republish original payload to source topic |
| `GET /v1/quality/scores` | viewer | dataset scores |
| `GET /v1/quality/runs?dataset=&limit=` | viewer | check history |
| `GET /v1/lineage/trace?node=dbt:gold.daily_revenue` | viewer | recursive upstream graph |
| `GET /v1/iceberg/snapshots?table=silver.enriched_events` | viewer | snapshot list via Trino |
| `GET /v1/iceberg/query` | operator | run a read-only SQL (SELECT only) through Trino |
| `WS /v1/ws/stream` | viewer | WebSocket: realtime metrics + alerts push (2s tick) |

Demo users (dev only, seeded by `scripts/seed_registry.py` into a `users` table):
`admin/pulse-admin` (admin), `operator/pulse-operator` (operator), `viewer/pulse-viewer` (viewer).
Add to §4 DDL: `CREATE TABLE IF NOT EXISTS users (username TEXT PRIMARY KEY, password_hash TEXT NOT NULL, role TEXT NOT NULL);`

---

## 10. Dashboard (React + TS + Vite, port 3000)

Reads `VITE_API_URL` (default `http://localhost:8002`), `VITE_WS_URL`
(default `ws://localhost:8002/v1/ws/stream`). Views: **Overview** (KPI cards +
events/sec sparkline), **Regions** (per-region health), **Anomalies** (live feed
+ history table), **Quality** (score gauges + run history), **Lineage**
(node/edge graph from `/v1/lineage/trace`). Login screen uses `/auth/token`.

---

## 11. Ports (host mappings, all in `infra/docker/docker-compose.yml`)

| Port | Service |
|---|---|
| 9094 | Kafka external listener (host clients) |
| 8085 | Schema Registry REST |
| 5432 | PostgreSQL |
| 9000 / 9001 | MinIO S3 / console |
| 8083 | Trino |
| 8123 / 9009 | ClickHouse HTTP / native |
| 8084 | Flink Web UI (jobmanager) |
| 18080 | Spark master Web UI |
| 6379 | Redis |
| 8001 | Feature store |
| 8002 | FastAPI |
| 3000 | Dashboard |
| 5001 | MLflow |
| 8086 | Airflow webserver |
| 9090 / 3001 | Prometheus / Grafana |
| 9101 | Producer metrics (host process, not compose) |
| 9102 | API metrics |
| 9103 | Quality service metrics |
| 9104 | Feature store metrics |
| 9105 | Ingest service metrics |
| 9106 | ML scoring service metrics |
| 9107 | Sink service metrics |
| 4317 / 4318 | OTel collector OTLP gRPC/HTTP |

---

## 12. Environment variable contract

Canonical list lives in `.env.example`. Services read them via
`shared/config.Settings` (host processes) or directly in compose `environment:`
blocks. **Never hardcode** a value that appears in `.env.example`.

Key cross-service variables: `KAFKA_BOOTSTRAP_SERVERS(_HOST)`,
`SCHEMA_REGISTRY_URL(_HOST)`, `POSTGRES_URL`, `ICEBERG_WAREHOUSE`,
`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` (MinIO creds), `CLICKHOUSE_*`,
`REDIS_PASSWORD` + `REDIS_URL` (Redis requires a password; compose sets
`--requirepass`), `MLFLOW_TRACKING_URI(_HOST)`, `API_JWT_SECRET`.

`API_JWT_SECRET` must be changed from its placeholder: the API and ingest
services **refuse to start** on the placeholder unless
`PULSESTREAM_ALLOW_INSECURE_SECRETS=1` is exported. The analogous ML escape
hatch is `PULSESTREAM_ALLOW_SYNTHETIC_TRAINING=1` (allows `models.train` to
fall back to synthetic rows when no lakehouse data exists).

---

## 13. Observability contracts

* Every Python service exposes Prometheus metrics on `:91xx/metrics`
  (see each service README) and is listed in
  `infra/docker/prometheus/prometheus.yml` scrape config. Fixed assignments:
  producers :9101 (host), api :9102, quality :9103, feature-extractor :9104,
  ingest :9105, ml-scorer :9106, sink :9107.
* Metric naming: `pulse_<subsystem>_<name>` with labels such as
  `{topic|dataset|status|severity}`. Implemented metrics:
  `pulse_events_total{topic}`, `pulse_producer_up`,
  `pulse_api_requests_total{route,status}`, `pulse_api_latency_seconds{route}`,
  `pulse_ingest_events_total{topic}`, `pulse_sink_records_total{topic,status}`,
  `pulse_sink_lag_seconds{topic}`, `pulse_anomalies_total{anomaly_type,severity,region}`,
  `pulse_quality_score{dataset}`, `pulse_quality_checks_total{status}`,
  `pulse_features_updated_total{topic}`, `pulse_processing_latency_seconds{topic}`,
  `pulse_ml_scores{model}`, `pulse_ml_alerts_total{severity}`.
* Grafana datasources & dashboards are provisioned from
  `infra/docker/grafana/provisioning/` (dashboards: Platform Overview,
  Pipeline Health, Data Quality, Anomalies).
* Python services emit OpenTelemetry traces via OTLP to the collector
  (best-effort; missing collector must not break the service).
