# PulseStream — Spark Lane

Spark 3.5.1 (PySpark only, no Scala) serves two roles:

1. **Streaming comparison lane** (`streaming_transactions.py`) — a Structured
   Streaming job that mirrors the transaction pipeline the Flink lane runs,
   for engine-to-engine comparison.
2. **Batch compaction** (`batch_compaction.py`) — the lakehouse batch job that
   deduplicates bronze into silver with idempotent MERGE statements.

## Engine comparison: Flink vs Spark

The transaction producer mirrors every record to `raw.transactions.spark`
as plain JSON (see `contracts/topics.yaml`), so the Spark lane can run without
an Avro deserializer dependency. Both engines therefore process identical
business events; the comparison isolates **processing semantics**, not
serialization:

| Aspect | Flink lane | Spark lane |
|---|---|---|
| Windows | 5s / 5m / 1h tumbling, event time | 1m tumbling, event time |
| Lateness | watermark 30s + allowedLateness 5m, late side output | watermark 2m, late events dropped |
| Output | `metrics.realtime` (Avro WindowMetric) | `metrics.realtime.spark` (JSON, same metric rows in spirit) |
| Anomaly path | CEP patterns + ML scorer -> `alerts.anomalies` | windowed fraud rule -> direct ClickHouse + Postgres insert |
| State | keyed state + checkpoints (exactly-once) | checkpoint dir + Kafka offsets (at-least-once, idempotent sinks) |
| Delivery | exactly-once two-phase-commit sinks | foreachBatch with idempotent writes |

Benchmarks (`benchmarks/`) replay recorded traffic through both lanes and
compare end-to-end latency, throughput and window-result equivalence.

## Jobs

### spark/streaming_transactions.py

- Reads `raw.transactions.spark` (JSON, Transaction Avro shape) from Kafka
  with `startingOffsets=earliest`, parses with `from_json` + explicit schema.
- Event-time watermark: `withWatermark("event_time", "2 minutes")`; the
  `timestamp` field is epoch milliseconds UTC.
- **Windowed metrics** (1m tumbling): `txn_count`, `completed_count`,
  `failed_count`, `revenue` (sum of amount where status=completed),
  `distinct_customers` -> Kafka `metrics.realtime.spark`, message key is the
  window key string `1m_<start>_<end>`, value JSON carries
  `window_start`/`window_end` (epoch ms), `window_size="1m"`, the wide
  columns and a `metrics` array of `{metric_name, metric_value}` rows
  (compatible in spirit with the `WindowMetric` contract).
- **Fraud detection** (1m tumbling, keyed by `customer_id`): if
  `sum(amount) > 5000` or `count > 20` in one window, `foreachBatch` writes a
  `FRAUD_SUSPECT` alert (`alert_id = "alr_" + uuid hex`, severity HIGH,
  details JSON) directly to:
  - ClickHouse `pulsestream.anomalies` via HTTP INSERT (port 8123), and
  - Postgres `anomaly_incidents` via psycopg (`ON CONFLICT DO NOTHING`).
- Checkpoints: `/opt/spark/checkpoints/streaming_transactions/{metrics,fraud}`.
  The job runs `awaitAnyTermination` and stops both queries on shutdown.

### spark/batch_compaction.py

Batch bronze -> silver over Iceberg. The `lakehouse` Spark catalog is the
**same JDBC catalog Trino uses** (JDBC catalog tables in the `pulsestream`
Postgres database, warehouse `s3://pulse-stream/warehouse` on MinIO), so
Spark MERGEs and Trino queries operate on identical metadata.

- `bronze.raw_events` -> `silver.enriched_events`: MERGE by `event_id`,
  keeping the row with max `ingested_at`; joins Postgres `dim_devices`
  (via `spark.read.jdbc`) to fill `region`, `device_type`, `firmware_version`
  (region defaults to `UNKNOWN`, matching the bronze contract).
- `bronze.raw_transactions` -> `silver.transactions`: MERGE by `transaction_id`.
- `bronze.raw_logs` -> `silver.logs`: MERGE by `log_id`.

Idempotent and re-runnable: identical re-runs produce no data change. The job
logs per-table counts (bronze rows, deduped rows, silver total) and exits 0.

## How jobs are submitted

The compose file mounts `spark/` at `/opt/pulsestream/spark_jobs/` in the
`spark-master` container.

```bash
# Streaming comparison job (Makefile target)
make run-spark
# equivalent to:
docker compose -f infra/docker/docker-compose.yml --profile core --profile streaming \
    exec spark-master /opt/spark/bin/spark-submit \
    /opt/pulsestream/spark_jobs/streaming_transactions.py

# Batch compaction (needs the Postgres JDBC driver on the classpath)
docker compose -f infra/docker/docker-compose.yml --profile core --profile streaming \
    exec spark-master /opt/spark/bin/spark-submit \
    --jars /opt/pulsestream/jars/postgresql-42.7.3.jar \
    /opt/pulsestream/spark_jobs/batch_compaction.py
```

Airflow's daily batch DAG invokes the compaction job with the same
`spark-submit` command (LocalExecutor shells out to `docker compose exec`).

## Configuration reference

All env vars are fixed in `.env.example` — do not rename.

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | streaming (Kafka source/sink) |
| `CLICKHOUSE_HOST` | `clickhouse` | fraud alerts (HTTP API) |
| `CLICKHOUSE_PORT` | `8123` | fraud alerts |
| `CLICKHOUSE_DB` | `pulsestream` | fraud alerts |
| `CLICKHOUSE_USER` | `default` | fraud alerts (HTTP basic auth) |
| `CLICKHOUSE_PASSWORD` | `clickhouse` | fraud alerts |
| `POSTGRES_HOST` | `postgres` | fraud alerts, JDBC catalog, dim_devices |
| `POSTGRES_PORT` | `5432` | same |
| `POSTGRES_DB` | `pulsestream` | same |
| `POSTGRES_USER` | `pulse` | same |
| `POSTGRES_PASSWORD` | `pulse` | same |
| `AWS_ACCESS_KEY_ID` | `pulsestream` | S3FileIO credentials (MinIO) |
| `AWS_SECRET_ACCESS_KEY` | `pulsestream-secret` | S3FileIO credentials (MinIO) |
| `MINIO_ENDPOINT` | `http://minio:9000` | S3 endpoint for the catalog |

Hard-coded contract constants (from `docs/DATA_CONTRACTS.md`):
topics `raw.transactions.spark` / `metrics.realtime.spark`, checkpoint root
`/opt/spark/checkpoints/streaming_transactions`, warehouse
`s3://pulse-stream/warehouse`, fraud thresholds 5000 / 20, anomaly type
`FRAUD_SUSPECT`.

## Operational notes

- Stop the streaming job with Ctrl+C (spark-submit runs in the foreground via
  `exec`); both queries stop cleanly and the SparkSession is closed.
- Restarting the streaming job resumes from the Kafka offsets stored in the
  checkpoint directories — delete a checkpoint dir to reprocess from
  `earliest`.
- The fraud `foreachBatch` sink retries per batch; failed batches fail the
  query (check `spark-master` logs) and are replayed after restart because
  offsets are only committed after a successful sink.
