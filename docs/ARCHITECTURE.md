# PulseStream — Architecture

Real-time digital operations & anomaly intelligence platform: a single event
backbone serves as data engineering platform, streaming platform, lakehouse,
data-quality platform, observability platform and ML/AI layer.

```text
                     DATA SOURCES (simulated)
      sensors / transactions / logs / batch CSV  / REST ingest
                          |
   ┌──────────────────────┴────────────────────────┐
   | Python producers (producers/)                 |  FastAPI ingest (api/ingest.py)
   | Avro + Schema Registry, chaos injection knobs |  batch CSV loader (scripts/)
   └──────────────────────┬────────────────────────┘
                          v
                  ┌───────────────┐
                  | Apache Kafka  |  KRaft, 10 topics, partitions/retention per contract
                  └───────┬───────┘
        ┌─────────────────┼──────────────────────┐
        v                 v                      v
   Flink jobs        Spark Structured       API sink service
   (flink/)          Streaming (spark/)     (api/sink_service.py)
   validate          JSON comparison lane        |
   enrich            fraud windowing             v
   aggregate(5s/5m/1h)   |                ClickHouse (ops analytics)
   CEP patterns          v                       |
   Iceberg sink     metrics.realtime.spark       |
        |                                        |
        v                                        |
 ┌───────────────────┐                           |
 | Apache Iceberg    |  MinIO S3 + JDBC catalog  |
 | bronze/silver/gold|                           |
 └─────────┬─────────┘                           |
   ┌───────┼──────────┐                          |
   v       v          v                          |
 Trino   Spark     dbt (gold models)             |
 (SQL)   (batch)      |                          |
                      v                          |
                 gold datasets ──────────────> Postgres (dims, quality, lineage)
                                                 |
   Airflow (batch orchestration)                 v
   quality suite, maintenance,        FastAPI realtime API + WebSocket
   features, ML training                       |
        |                                      v
        v                              React dashboard
   MLflow + Feature Store(Redis)       (overview/regions/anomalies/quality/lineage)
        |
        v
   ML scoring service --alerts.anomalies--> Kafka --> ClickHouse/Postgres --> dashboard

   Observability: Prometheus + Grafana + OTel collector, /metrics on every service
```

## Component map

| Layer | Component | Role | Compose profile |
|---|---|---|---|
| Ingestion | `producers/` (host) | simulated traffic: sensors, transactions, logs; injects malformed/schema-violation/duplicate/late/out-of-order events | — |
| Ingestion | `api/ingest.py` | REST endpoint accepting single events → Kafka | app |
| Bus | Kafka (KRaft) | durable event backbone, replayable, partitioned by entity | core |
| Contracts | Schema Registry | Avro subjects, BACKWARD compatibility, evolution demo | core |
| Stream | Flink session cluster | validation, enrichment, event-time windows, CEP, Iceberg sink (exactly-once, checkpoints) | streaming |
| Stream | Spark Structured Streaming | parallel JSON lane for engine comparison | streaming |
| Lakehouse | MinIO + Iceberg + Trino | bronze/silver/gold, time travel, federated SQL | core/streaming |
| Batch | dbt + Spark batch | gold models, dedup MERGE, weekly compaction | streaming (jobs) |
| Ops DB | PostgreSQL | device registry, quality results, lineage graph, incidents | core |
| Ops analytics | ClickHouse | sub-second dashboards over metrics/anomalies/events | core |
| Orchestration | Airflow | daily batch, quality suite, Iceberg maintenance, features, ML retraining | governance |
| Quality | `quality/` | Great-Expectations-style suite → `quality_results`, Data Quality Score | quality |
| ML | `models/` + MLflow + Redis | feature pipeline, IsolationForest training, realtime scoring | ml / app |
| Serving | `api/` | FastAPI: REST + WebSocket, OAuth2/JWT, RBAC | app |
| UI | `dashboard/` | React + TypeScript + Tailwind | app |
| Observability | Prometheus, Grafana, OTel | metrics, dashboards, traces | observability |
| Reliability | `chaos/` | broker kill, job kill, poison events, DLQ storm, consumer crash | — |
| Evidence | `benchmarks/` | throughput/latency runs, engine comparison, published report | — |

## Stream processing design (Flink)

* **Event time everywhere**: `timestamp` field drives watermarks
  (`forBoundedOutOfOrderness(30s)`), allowed lateness 5 min; late events go to a
  side output counted in `WindowMetric.late_events` and mirrored to DLQ as
  `QUALITY_CHECK_FAILED`/late records.
* **Windows**: 5 s / 5 m / 1 h tumbling windows per device and per region on
  `enriched.events`, emitted to `metrics.realtime` (contract `WindowMetric`).
* **Stateful dedup**: keyed state with TTL (10 min) on `event_id` in validate job;
  duplicates → DLQ `DUPLICATE_EVENT`.
* **CEP**: two pattern families keyed by entity with a 10-minute window:
  * Security: ≥2 login failures → password reset → login from new country →
    large transaction → `SECURITY_ANOMALY`.
  * Equipment: rising temperature AND rising vibration AND rising pressure
    across 3 consecutive windows → `PREDICTED_EQUIPMENT_FAILURE`.
* **Enrichment**: interval join / async lookup of `enriched.events` against a
  periodically refreshed Postgres `dim_devices` broadcast state.
* **Iceberg sink**: upsert sink to `bronze.*` with exactly-once checkpoints on
  MinIO (`file:///opt/flink/checkpoints` in session mode; S3-backed savepoints
  documented for K8s).

## Lakehouse design

* **Bronze**: append-only, every raw record plus Kafka coordinates
  (topic/partition/offset) — full replayability.
* **Silver**: deduplicated + enriched; Flink batch compaction job MERGEs bronze
  into silver idempotently (safe to re-run on the same offsets).
* **Gold**: dbt models on top of silver, built by Airflow `daily_gold` DAG;
  `weekly_maintenance` runs Iceberg `expire_snapshots` + `rewrite_data_files`.
* **Time travel**: snapshots retained (min 5, max age 7d by default); the API
  exposes snapshot listing and `FOR VERSION AS OF` passthrough queries.

## Fault tolerance

* Kafka: `acks=all`, `min.insync.replicas=1` (single broker locally; 3 on K8s),
  infinite producer retries with backoff.
* Flink: checkpointing every 10 s, `EXACTLY_ONCE`, restart strategy
  fixed-delay(∞, 10 s). Chaos scenarios prove checkpoint → replay → no loss.
* Consumers: idempotent sinks (MERGE by `event_id`/`alert_id`), DLQ for poison.
* API/DB outages: sink service buffers to Kafka (no offset commit until
  ClickHouse ack) — at-least-once + idempotent inserts.

## Security

* OAuth2 password → JWT (HS256) with roles `viewer/operator/admin`; RBAC per
  endpoint (see DATA_CONTRACTS §9).
* TLS & network policies provided at the K8s layer (`infra/k8s/`); the local
  compose stack is dev-only and binds localhost.
* Secrets: `.env` (git-ignored), `.env.example` ships placeholders only;
  production path uses Sealed Secrets / SOPS (documented in RUNBOOK).

## Run modes

| Mode | Command | What runs |
|---|---|---|
| Core only | `make up-core` | Kafka, registry, Postgres, MinIO, ClickHouse, Redis |
| + streaming | `make up-streaming` | Flink, Trino, Spark |
| + apps | `make up-app` | API, dashboard, feature store, sink service |
| + governance | `make up-governance` | Airflow + quality service |
| + observability | `make up-observability` | Prometheus, Grafana, exporters, OTel |
| Everything | `make up-all` | all profiles |

Resource guidance: core ≈ 4 GB RAM, full stack ≈ 10–12 GB. Each profile starts
independently so reduced topologies are a supported, documented state — not an
accident.
