# PulseStream — Real-Time Data Platform & Anomaly Intelligence

A production-style, single-repo data platform that is simultaneously a **data
engineering platform, streaming platform, lakehouse, data-quality platform,
observability platform and ML layer**:

```text
producers (Avro + Schema Registry)   REST ingest   batch CSV
            \                          |           /
             v                         v          v
                     Apache Kafka (KRaft, 10 topics)
        ┌───────────────┼──────────────────────┐
        v               v                      v
   Apache Flink    Spark Structured       API sink service
   validate        Streaming (JSON        (idempotent,
   enrich          comparison lane)       at-least-once)
   aggregate 5s/5m/1h        │                │
   CEP (security/equipment)  v                v
   Iceberg sink         metrics lane      ClickHouse (ops analytics)
        │
        v
   Apache Iceberg (bronze/silver/gold)  ← MinIO S3 + JDBC catalog
   ┌────────┼─────────┐
   v        v         v
  Trino   Spark    dbt gold models ──→ PostgreSQL (dims/quality/lineage)
                                        │
   Airflow (batch: quality, maintenance, features, ML retrain)
        │
        v
   MLflow + Redis feature store + IsolationForest scoring
        │
        v
   FastAPI (OAuth2/JWT, WebSocket) → React dashboard
```

Every event path is deliberate: Flink handles the stateful, exactly-once,
event-time lane; Spark runs a parallel JSON lane so the two engines can be
compared on processing semantics, not serialization.

## Quickstart

Prerequisites: Docker Desktop (≈10–12 GB RAM for the full stack, ≈4 GB for
core only), Python 3.11+, GNU make (or run the underlying commands — every
Makefile target is a single line).

```bash
cp .env.example .env          # defaults match compose; edit only to override

make up-core                  # Kafka, Schema Registry, Postgres, MinIO, ClickHouse, Redis
make up-streaming             # Flink session cluster, Trino, Spark (bootstrap needs Trino)
make bootstrap                # topics + Avro schemas (v1→v2 evolution) + registries + Iceberg DDL
make submit-flink             # build + submit the 5 Flink jobs

make demo                     # synthetic traffic: sensors, transactions, logs (rate via PRODUCER_RATE)

make up-app                   # FastAPI, React dashboard, feature store, sink service
make up-governance            # Airflow + data-quality service
make up-observability         # Prometheus, Grafana, OTel
make up-ml                    # MLflow
```

Then browse:

| Surface | URL |
|---|---|
| React dashboard | http://localhost:3000 |
| FastAPI (OpenAPI) | http://localhost:8002/docs |
| Grafana (admin / pulsestream) | http://localhost:3001 |
| Flink UI | http://localhost:8084 |
| MinIO console (pulsestream / pulsestream-secret) | http://localhost:9001 |
| Airflow | http://localhost:8086 |
| MLflow | http://localhost:5001 |

## Run modes

Each compose profile starts independently — a reduced topology is a supported,
documented state, not an accident.

| Mode | Command | What runs |
|---|---|---|
| Core only | `make up-core` | Kafka, registry, Postgres, MinIO, ClickHouse, Redis |
| + streaming | `make up-streaming` | Flink, Trino, Spark |
| + apps | `make up-app` | API, dashboard, feature store, sink service |
| + governance | `make up-governance` | Airflow + quality service |
| + observability | `make up-observability` | Prometheus, Grafana, exporters, OTel |
| + ML | `make up-ml` | MLflow |
| Everything | `make up-all` | all profiles |

## Repository map

| Path | Role |
|---|---|
| `docs/ARCHITECTURE.md` | component map, stream-processing design, fault tolerance |
| `docs/DATA_CONTRACTS.md` | the contract: topics, Avro schemas, DDL, DLQ reasons, env vars |
| `contracts/` | `topics.yaml` (topic registry) + `schemas/*.avsc` (Avro) |
| `producers/` | simulated traffic with chaos knobs (malformed, duplicates, late, out-of-order) |
| `flink/` | Java 11 Flink jobs (validate, enrich, aggregate, CEP, Iceberg sink) |
| `spark/` | Structured Streaming comparison lane + batch compaction |
| `api/` | FastAPI: REST + WebSocket, OAuth2/JWT RBAC, ingest, sink service |
| `dashboard/` | React + TypeScript + Tailwind |
| `quality/` | data-quality suite → `quality_results` + Data Quality Score |
| `models/` | feature pipeline, IsolationForest training (MLflow), realtime scoring |
| `dbt/` | gold models on silver tables |
| `airflow/` | DAGs: daily gold, quality, Iceberg maintenance, features, ML retrain |
| `scripts/` | bootstrap (topics/schemas/registry/Iceberg DDL), Flink submission, maintenance |
| `infra/docker/` | compose file + per-service configs (Flink, Trino, ClickHouse, Grafana, …) |
| `chaos/` | reliability scenarios: broker kill, job kill, poison events, DLQ storm, consumer crash |
| `benchmarks/` | throughput/latency harness + published run reports |
| `tests/` | pytest unit + integration suite |

## Stream processing (Flink)

Five jobs, submitted by `make submit-flink` (builds the shaded jar first):

1. **ValidateJob** — schema + range validation, stateful dedup (10 min TTL),
   event-time watermarks (30 s out-of-orderness, 5 min allowed lateness);
   invalid → DLQ with an enumerated `failure_reason`.
2. **EnrichmentJob** — joins `validated.events` against Postgres `dim_devices`
   (broadcast state, periodically refreshed) → `enriched.events`.
3. **AggregationJob** — 5 s / 5 m / 1 h tumbling windows per device and per
   region → `metrics.realtime` (`WindowMetric` contract).
4. **CepJob** — security sequence (login failures → password reset →
   new-country login → large transaction) and equipment degradation (rising
   temp + vibration + pressure over 3 consecutive windows) → `alerts.anomalies`.
5. **IcebergSinkJob** — exactly-once writes into `bronze.*` / `silver.*` via the
   JDBC catalog (MinIO warehouse).

All sinks emit Confluent-framed Avro registered in the Schema Registry;
checkpointing is `EXACTLY_ONCE` every 10 s.

## Evidence, not claims

* `make benchmark BENCHMARK_RATE=1000 BENCHMARK_DURATION_SEC=60` — sustains a
  target rate, measures achieved throughput, validation latency, DLQ growth and
  consumer lag; appends a row to `benchmarks/README.md`.
* `make chaos CHAOS_SCENARIO=broker_kill` — kill broker / jobs / consumers,
  inject poison events and schema breaks; each scenario reports data-loss and
  recovery time.

## Data quality

`make quality` runs the suite (null rates, ranges, duplicate rate, schema
conformance) over the lakehouse and Kafka topics and records per-dataset
scores in `quality_results` / `quality_scores`.

## ML layer

`make ml-train` trains an IsolationForest on gold features (logged to MLflow);
`make ml-backtest` evaluates it historically; the scoring service consumes
`enriched.events`, reads features from the Redis store and publishes
`ML_ANOMALY` alerts to `alerts.anomalies`.

## Development

```bash
make install-dev    # pip install -r requirements-dev.txt
make test           # pytest tests -m "not e2e"
make lint           # ruff check + format check
make typecheck      # mypy shared quality models api
```

Environment contract: `docs/DATA_CONTRACTS.md` §12 and `.env.example`
(never commit a real `.env`). The API and ingest services refuse to start on
the placeholder `API_JWT_SECRET`; the shipped dev default works out of the
box, but rotate it for anything shared or production-facing. Redis requires
a password (default in `.env.example`); Flink sinks commit transactionally,
so consumers read with `isolation.level=read_committed`.

## Observability

Every service exposes `/metrics` (ports 9101–9107) scraped by Prometheus;
Grafana ships provisioned dashboards (platform overview, pipeline health,
data quality, anomalies); the OTel collector receives traces.
