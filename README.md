<div align="center">

<img src="assets/logo.svg" alt="PulseStream Logo" width="140" height="140" />

# PulseStream

### Real-Time Data Platform & Anomaly Intelligence

> **One repo. Every layer.** Stream processing · Lakehouse · Data Quality · Observability · ML — wired together on a single Kafka backbone.

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Flink](https://img.shields.io/badge/Flink-1.18-E6526F?style=for-the-badge&logo=apacheflink&logoColor=white)](https://flink.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React](https://img.shields.io/badge/React-18-61DAFB?style=for-the-badge&logo=react&logoColor=black)](https://react.dev/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](infra/docker/docker-compose.yml)

**[Documentation](docs/ARCHITECTURE.md) · [Data Contracts](docs/DATA_CONTRACTS.md) · [Live Dashboard](http://localhost:3000)**

</div>

---

<div align="center">

### Built with passion by **Mohamed El Haddioui**

[![GitHub](https://img.shields.io/badge/GitHub-MOHAMED--EL--HADDIOUI-181717?style=flat&logo=github)](https://github.com/MOHAMED-EL-HADDIOUI/PulseStream)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Mohamed%20El%20Haddioui-0A66C2?style=flat&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/)
[![Portfolio](https://img.shields.io/badge/Portfolio-mohamedelhaddioui.netlify.app-00C7B7?style=flat&logo=netlify&logoColor=white)](https://mohamedelhaddioui.netlify.app/)
[![Email](https://img.shields.io/badge/Email-mohamedelhaddioui99@gmail.com-EA4335?style=flat&logo=gmail&logoColor=white)](mailto:mohamedelhaddioui99@gmail.com)

*Data Engineering · Streaming Systems · Platform Architecture · ML Systems*

</div>

---

## ✨ Why PulseStream?

Most demos stream *or* store *or* score — PulseStream does **all five at once**, and proves it with evidence instead of claims:

| Platform in one repo | What it proves |
|---|---|
| 🏗️ **Data Engineering** | Iceberg bronze → silver → gold with time travel, dbt models, Airflow orchestration |
| 🌊 **Streaming** | Flink exactly-once + Spark parallel lane — same data, different semantics |
| 🏛️ **Lakehouse** | MinIO S3 + JDBC catalog + Trino federated SQL |
| ✅ **Data Quality** | Great-Expectations-style suite → `quality_results` + Data Quality Score |
| 🔭 **Observability** | Prometheus + Grafana + OTel traces, `/metrics` on every service |
| 🤖 **ML Layer** | Redis Feature Store + IsolationForest + MLflow + real-time scoring |

> Every event path is deliberate: **Flink** owns the stateful, exactly-once, *event-time* lane; **Spark** runs a parallel JSON lane — so the two engines are compared on *processing semantics*, not serialization.

---

## 🏗️ Architecture at a Glance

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
   FastAPI (OAuth2/JWT, WebSocket) → React dashboard  ✨
```

Detailed component map → [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · Contracts → [`docs/DATA_CONTRACTS.md`](docs/DATA_CONTRACTS.md)

---

## 🚀 Quickstart — 60 seconds to streaming

**Prerequisites:** Docker Desktop (≈10–12 GB RAM full stack, ≈4 GB core only) · Python 3.11+ · GNU make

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

### 🌐 Browse the platform

| Surface | URL | Credentials |
|---|:---|:---|
| **React Dashboard** | http://localhost:3000 | login via `admin / pulse-admin` |
| **FastAPI (OpenAPI)** | http://localhost:8002/docs | OAuth2 JWT |
| **Grafana** | http://localhost:3001 | `admin / pulsestream` |
| **Flink UI** | http://localhost:8084 | — |
| **MinIO Console** | http://localhost:9001 | `pulsestream / pulsestream-secret` |
| **Airflow** | http://localhost:8086 | `admin / pulsestream-airflow-dev` |
| **MLflow** | http://localhost:5001 | — |

---

## 🎮 Run Modes — Reduced topologies are first-class

Each `docker compose` profile starts independently. No broken state, just less scope.

| Mode | Command | What runs |
|:---|:---|:---|
| Core only | `make up-core` | Kafka, registry, Postgres, MinIO, ClickHouse, Redis |
| + streaming | `make up-streaming` | Flink, Trino, Spark |
| + apps | `make up-app` | API, dashboard, feature store, sink service |
| + governance | `make up-governance` | Airflow + quality service |
| + observability | `make up-observability` | Prometheus, Grafana, exporters, OTel |
| + ML | `make up-ml` | MLflow |
| **Everything** | `make up-all` | all profiles |

---

## 🗂️ Repository Map

| Path | Role |
|:---|:---|
| `docs/ARCHITECTURE.md` | component map, stream-processing design, fault tolerance |
| `docs/DATA_CONTRACTS.md` | **the contract**: topics, Avro schemas, DDL, DLQ reasons, env vars |
| `contracts/` | `topics.yaml` + `schemas/*.avsc` (Avro) |
| `producers/` | simulated traffic with chaos knobs (malformed, duplicates, late, out-of-order) |
| `flink/` | Java 11 Flink jobs (validate, enrich, aggregate, CEP, Iceberg sink) |
| `spark/` | Structured Streaming comparison lane + batch compaction |
| `api/` | FastAPI: REST + WebSocket, OAuth2/JWT RBAC, ingest, sink service |
| `dashboard/` | React + TypeScript + Tailwind + Recharts |
| `quality/` | data-quality suite → `quality_results` + Data Quality Score |
| `models/` | feature pipeline, IsolationForest (MLflow), realtime scoring |
| `dbt/` | gold models on silver tables |
| `airflow/` | DAGs: daily gold, quality, Iceberg maintenance, features, ML retrain |
| `scripts/` | bootstrap (topics/schemas/registry/Iceberg DDL), Flink submission, maintenance |
| `infra/docker/` | compose file + per-service configs (Flink, Trino, ClickHouse, Grafana …) |
| `chaos/` | reliability scenarios: broker kill, job kill, poison events, DLQ storm |
| `benchmarks/` | throughput/latency harness + published run reports |
| `tests/` | pytest unit + integration suite |

---

## ⚡ Stream Processing — The 5 Flink Jobs

Submitted by `make submit-flink` (builds the shaded jar first — `mvn -f flink/pom.xml package`):

1. **ValidateJob** — schema + range validation, stateful dedup (10 min TTL), event-time watermarks (30s OOO, 5 min lateness); invalid → DLQ with `failure_reason`
2. **EnrichmentJob** — joins `validated.events` against Postgres `dim_devices` (broadcast state, periodic refresh) → `enriched.events`
3. **AggregationJob** — 5s / 5m / 1h tumbling windows per device & region → `metrics.realtime`
4. **CepJob** — security sequence (login failures → password reset → new-country login → large transaction) + equipment degradation (rising temp/vibration/pressure over 3 windows) → `alerts.anomalies`
5. **IcebergSinkJob** — exactly-once writes into `bronze.*` / `silver.*` via JDBC catalog (MinIO warehouse)

> All sinks emit **Confluent-framed Avro** registered in the Schema Registry. Checkpointing is `EXACTLY_ONCE` every 10s.

---

## 🧪 Evidence, not Claims

```bash
make benchmark BENCHMARK_RATE=1000 BENCHMARK_DURATION_SEC=60
# sustains target rate → measures throughput, validation latency, DLQ growth, consumer lag
# appends a row to benchmarks/README.md

make chaos CHAOS_SCENARIO=broker_kill
# kill broker / jobs / consumers, inject poison events & schema breaks
# each scenario reports data-loss and recovery time

make quality
# null rates, ranges, duplicate rate, schema conformance → quality_results / quality_scores
```

---

## 🤖 ML Layer

```bash
make ml-train      # IsolationForest on gold features → MLflow
make ml-backtest   # evaluate historically
```

The **scoring service** consumes `enriched.events`, reads features from Redis (`feat:device:{id}`) and publishes `ML_ANOMALY` alerts to `alerts.anomalies` when `score > 0.75`.

---

## 🛠️ Development

```bash
make install-dev   # pip install -r requirements-dev.txt
make test          # pytest tests -m "not e2e"
make lint          # ruff check + format check
make typecheck     # mypy shared quality models api
```

See [`AGENTS.md`](AGENTS.md) for stack topology, env gotchas (`MINIO_ENDPOINT` host override), and startup guards.

> **Environment contract:** `docs/DATA_CONTRACTS.md` §12 + `.env.example` (never commit `.env`). API/ingest refuse to start on placeholder `API_JWT_SECRET` unless `PULSESTREAM_ALLOW_INSECURE_SECRETS=1`. Redis requires a password. Flink sinks are transactional — consumers use `isolation.level=read_committed`.

---

## 🔭 Observability

Every service exposes `/metrics` (ports `9101–9107`) scraped by Prometheus. Grafana ships provisioned dashboards: **Platform Overview** · **Pipeline Health** · **Data Quality** · **Anomalies**. OTel collector receives traces at `:4317`.

---

## 🧰 Tech Stack

<p align="center">

![Kafka](https://img.shields.io/badge/Kafka-231F20?style=flat&logo=apachekafka&logoColor=white)
![Flink](https://img.shields.io/badge/Flink-E6526F?style=flat&logo=apacheflink&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Iceberg-2496ED?style=flat&logo=apache&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-DD00A1?style=flat&logo=trino&logoColor=white)
![Postgres](https://img.shields.io/badge/Postgres-4169E1?style=flat&logo=postgresql&logoColor=white)
![ClickHouse](https://img.shields.io/badge/ClickHouse-FFCC01?style=flat&logo=clickhouse&logoColor=black)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=flat&logo=redis&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-C72E49?style=flat&logo=minio&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-0194E2?style=flat&logo=mlflow&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat&logo=fastapi&logoColor=white)
![React](https://img.shields.io/badge/React-61DAFB?style=flat&logo=react&logoColor=black)

</p>

---

<div align="center">

## 👨‍💻 Author

### Mohamed El Haddioui

**Data Engineer · Streaming Systems · Platform Architect**

*Passionate about building production-grade data platforms that are observable, testable, and brutally honest about their guarantees.*

[![GitHub](https://img.shields.io/badge/GitHub-View%20Profile-181717?style=for-the-badge&logo=github)](https://github.com/MOHAMED-EL-HADDIOUI)
[![PulseStream Repo](https://img.shields.io/badge/PulseStream-Repository-00ADD8?style=for-the-badge&logo=github)](https://github.com/MOHAMED-EL-HADDIOUI/PulseStream)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/)
[![Portfolio](https://img.shields.io/badge/Portfolio-Visit%20Website-00C7B7?style=for-the-badge&logo=google-chrome&logoColor=white)](https://mohamedelhaddioui.netlify.app/)
[![Email](https://img.shields.io/badge/Email-Get%20in%20Touch-EA4335?style=for-the-badge&logo=gmail&logoColor=white)](mailto:mohamedelhaddioui99@gmail.com)

```text
GitHub:    https://github.com/MOHAMED-EL-HADDIOUI/PulseStream
LinkedIn:  https://www.linkedin.com/in/mohamed-el-haddioui-ba8ba8170/
Email:     mohamedelhaddioui99@gmail.com
Portfolio: https://mohamedelhaddioui.netlify.app/
```

*If PulseStream helped you, a ⭐ on GitHub is the best thank you — and feel free to reach out for collaborations, freelance, or just to talk streaming architectures.*

---

<sub>© 2026 Mohamed El Haddioui · Built with ❤️ for the data community · Licensed under MIT</sub>

</div>
