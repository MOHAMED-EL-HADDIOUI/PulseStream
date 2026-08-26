# PulseStream - Docker infrastructure

Local, profile-based compose stack for the whole platform. Compose file:
`infra/docker/docker-compose.yml` (path is fixed; the Makefile wraps it).

## Quickstart

```bash
# 0. Create the runtime env file (repo root). Compose interpolates ${VAR}
#    from it; every variable also has a built-in default so
#    `docker compose config` works before this step.
cp .env.example .env

# 1. Core backbone: Kafka, Schema Registry, Postgres, MinIO, ClickHouse, Redis
make up-core

# 2. Topics, Avro schemas, registries, Iceberg DDL (host python, needs .env)
make bootstrap

# 3. Stream processing: Flink session cluster, Trino, Spark
make up-streaming

# 4. Application services: API, feature store, ingest, dashboard
make up-app

# 5. Submit the Flink jobs / start the Spark comparison lane
make submit-flink
make run-spark

# 6. Governance (Airflow + quality service) and observability
make up-governance
make up-observability

# 7. ML layer
docker compose -f infra/docker/docker-compose.yml --profile core --profile ml up -d --build

# 8. Generate traffic (host process; metrics on :9101)
make demo

# Everything at once:
make up-all

# Tear down (all profiles):
make down
```

First build downloads base images + Maven jars (Flink/Spark/Trino), so give it
several minutes on a cold cache.

## Profile matrix

| Profile | `make` target | Services | Requires |
|---|---|---|---|
| `core` | `up-core` | kafka, registry-db, schema-registry, postgres, minio, minio-init, clickhouse, redis | - |
| `streaming` | `up-streaming` | jobmanager, taskmanager, spark-master, spark-worker, trino | core |
| `app` | `up-app` | api, feature-store, ingest, dashboard | core (+streaming for Trino-backed API endpoints) |
| `quality` | `up-governance` | quality-service | core |
| `governance` | `up-governance` | airflow-init (oneshot), airflow-webserver, airflow-scheduler | core |
| `observability` | `up-observability` | prometheus, grafana, kafka-exporter, node-exporter, otel-collector | core |
| `ml` | (direct compose) | mlflow | - |

Reduced topologies are a supported state: services tolerate missing optional
dependencies (e.g. the API degrades gracefully when Trino is down; OTel export
is best-effort).

## Ports (host mappings - must match docs/DATA_CONTRACTS.md section 11)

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
| 8002 | FastAPI (+ 9102 metrics) |
| 8090 | Ingest API |
| 3000 | Dashboard |
| 5001 | MLflow |
| 8086 | Airflow webserver |
| 9090 / 3001 | Prometheus / Grafana |
| 9308 | kafka-exporter |
| 9100 | node-exporter |
| 9101 | Producer metrics (host process, not compose) |
| 9102 / 9103 / 9104 / 9105 | api / quality / feature-store / ingest metrics |
| 4317 / 4318 | OTel collector OTLP gRPC / HTTP |

## Resource estimates

| Topology | RAM |
|---|---|
| core only | ~4 GB |
| core + streaming | ~7 GB |
| full stack (`up-all`) | ~10-12 GB |

Biggest consumers: Kafka + ClickHouse (~1.5 GB), Flink jobmanager +
taskmanager (~1.5 GB), Airflow trio (~1.2 GB), Spark master/worker (~1.5 GB),
Trino JVM (2 GB heap cap in `trino/jvm.config`).

## Credentials (dev defaults, all from .env)

| System | User / password |
|---|---|
| Postgres `pulsestream` | pulse / pulse |
| Schema Registry DB | apicurio / apicurio |
| ClickHouse | default / clickhouse |
| MinIO | pulsestream / pulsestream-secret |
| Airflow webserver | admin / admin |
| Grafana | admin / pulsestream |
| Demo API users | admin/pulse-admin, operator/pulse-operator, viewer/pulse-viewer |

## Build contexts

| Image | Context | Dockerfile |
|---|---|---|
| pulsestream/python:dev | repo root | `infra/docker/Dockerfile.python` |
| pulsestream/dashboard:dev | repo root | `infra/docker/Dockerfile.dashboard` |
| pulsestream/flink:dev | `infra/docker/flink` | `Dockerfile.flink` |
| pulsestream/spark:dev | `infra/docker/spark` | `Dockerfile.spark` |
| pulsestream/trino:dev | `infra/docker/trino` | `Dockerfile.trino` |
| pulsestream/airflow:dev | `infra/docker/airflow` | `Dockerfile.airflow` |
| pulsestream/mlflow:dev | `infra/docker/mlflow` | `Dockerfile.mlflow` |

The Python base image copies `shared/ api/ quality/ models/ producers/
scripts/ contracts/` and `requirements.txt`; compose sets the per-service
command. If `dashboard/Dockerfile` exists, prefer it over the fallback here.

## Fallbacks & troubleshooting

- **Apicurio image unavailable.** If `apicurio/apicurio-registry-sql:2.5.11.Final`
  cannot be pulled, switch to the in-memory dev image
  `apicurio/apicurio-registry-mem:2.5.11.Final` and drop the `REGISTRY_DATASOURCE_*`
  env vars / `registry-db` dependency (schemas are lost on restart - dev only).
- **Trino Iceberg JDBC catalog property names.** This stack pins
  `trinodb/trino:436`, where `iceberg.jdbc-catalog.connection-url` (dash form)
  is correct. If you upgrade Trino and the coordinator fails with
  "Configuration property ... does not match", try the dot-form spelling:
  `iceberg.jdbc.catalog.connection-url`, `iceberg.jdbc.catalog.connection-user`,
  `iceberg.jdbc.catalog.connection-password`,
  `iceberg.jdbc.catalog.default-warehouse-dir` in `trino/catalog/iceberg.properties`.
- **Flink usrlib mount.** `../../flink/target:/opt/flink/usrlib` may not exist
  yet; `scripts/submit_flink_jobs.py` uploads job jars via the REST API anyway,
  so this mount is a convenience, not a requirement.
- **Healthchecks vs profiles.** Cross-profile `depends_on` conditions only fire
  when the dependency is part of the same `up` invocation (Makefile targets
  always include the required lower profiles). Starting `--profile app` alone
  without core will fail fast on unmet health conditions - that is intended.
- **Producer metrics.** Producers run on the host (`make demo`) and expose
  `:9101/metrics`; Prometheus reaches them via `host.docker.internal`.
- **minio-init.** One-shot bucket creation (`pulse-stream`); safe to re-run, it
  uses `--ignore-existing`.

## Notes on state

All stateful data lives in named volumes: `kafka-data`, `registry-pg-data`,
`pg-data`, `minio-data`, `ch-data`, `flink-checkpoints`, `spark-checkpoints`,
`mlflow-data`, `prometheus-data`, `grafana-data`. `make down` keeps volumes;
remove them with `docker compose -f infra/docker/docker-compose.yml --profile '*' down -v`
for a factory reset.
