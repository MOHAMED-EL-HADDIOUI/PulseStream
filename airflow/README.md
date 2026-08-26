# PulseStream Airflow DAGs

Batch orchestration layer for the platform: scheduled governance jobs (quality,
gold builds, lakehouse upkeep, ML lifecycle) plus a manual backfill trigger.
Real-time processing stays in Kafka/Flink/Spark; Airflow owns everything
scheduled.

## DAG catalog

| DAG | Schedule | Tasks | Purpose |
|---|---|---|---|
| `pulsestream_daily` | `@daily` | `run_quality_suite` -> `build_gold` -> `snapshot_report` | Quality gate, dbt gold build, Iceberg snapshot health report |
| `pulsestream_weekly_maintenance` | `@weekly` | `expire_snapshots` -> `compact` -> `train_model` -> `backtest` | Iceberg snapshot expiry (7d) + small-file compaction, ML retrain + backtest |
| `pulsestream_backfill` | `None` (manual) | `generate_samples` -> `load_samples` | Regenerate a 7-day deterministic sample corpus and load it into a raw topic |

### pulsestream_daily

1. `run_quality_suite` -- `python -m quality.run_suite --strict`
2. `build_gold` -- `cd /opt/pulsestream/dbt && dbt deps && dbt run --profiles-dir .`
3. `snapshot_report` -- queries Iceberg snapshot metadata (reuses
   `scripts/iceberg_maintenance.py` helpers in-process, subprocess fallback) and
   logs per-table snapshot counts.

Failure policy: the quality suite is a reporting gate, not a blocking one. It
has `on_failure_callback` (logs the failure + pushes an XCom), while
`build_gold` uses `trigger_rule=ALL_DONE` so the daily gold refresh never gets
skipped because of a soft quality issue.

### pulsestream_weekly_maintenance

Sequential by design: expire before compact (expiry shrinks metadata first),
compact before ML retrain (training reads gold/silver built on tidy files).

1. `expire_snapshots` -- `python scripts/iceberg_maintenance.py --expire --retain-days 7`
2. `compact` -- `python scripts/iceberg_maintenance.py --compact`
3. `train_model` -- `python -m models.train`
4. `backtest` -- `python -m models.backtest`

### pulsestream_backfill

Manually triggered (Airflow UI: Play button, or `airflow dags trigger`).

| Param | Default | Meaning |
|---|---|---|
| `dir` | `/tmp/pulsestream_backfill` | Writable corpus directory |
| `topic` | `raw.events` | `raw.events` or `raw.transactions` |

Example:

```bash
docker compose -f infra/docker/docker-compose.yml --profile core --profile governance \
  exec airflow-webserver \
  airflow dags trigger -c '{"dir": "/tmp/pulsestream_backfill", "topic": "raw.transactions"}' \
  pulsestream_backfill
```

The generator writes to `params.dir` instead of the repo (see below) and only
creates the corpus file matching the selected topic, because
`scripts/batch_csv_loader.py` loads every `.csv` in `--dir` into one topic.

## How compose mounts them

`infra/docker/docker-compose.yml` (profile `governance`, started with
`make up-governance`) mounts, on `airflow-init`, `airflow-webserver` and
`airflow-scheduler`:

```yaml
volumes:
  - ../../airflow/dags:/opt/airflow/dags:ro   # this directory -> DAG folder
  - ../../:/opt/pulsestream:ro                # whole repo -> /opt/pulsestream
environment:
  PYTHONPATH: /opt/pulsestream
```

So the DAG files in this folder appear under `/opt/airflow/dags` and every
`python -m ...` / `scripts/*.py` invocation resolves against the repo copy at
`/opt/pulsestream`.

Note: `/opt/pulsestream` is mounted **read-only**. DAG tasks therefore never
write into the repo; anything that produces files (e.g. the backfill corpus)
writes to a scratch directory like `/tmp` instead, and task commands use
`cwd=/opt/pulsestream`.

## Connection assumptions

All connectivity is **env-based -- no Airflow connections are required** by
these DAGs:

- The compose env block sets `PYTHONPATH=/opt/pulsestream` and loads the root
  `.env` (copy of `.env.example`), so `shared.config.get_settings()` resolves
  in-network endpoints: `TRINO_URL` (`http://trino:8080`), `POSTGRES_URL`,
  `KAFKA_BOOTSTRAP_SERVERS` (`kafka:9092`), `SCHEMA_REGISTRY_URL`,
  `CLICKHOUSE_*`, `MLFLOW_TRACKING_URI`.
- `AIRFLOW_CONN_POSTGRES_DEFAULT`, `AIRFLOW_CONN_MINIO_DEFAULT` and
  `AIRFLOW_CONN_TRINO_DEFAULT` exist in the compose environment for future
  hook-based operators; the current DAGs deliberately avoid them and shell out
  to the repo's own scripts so there is exactly one execution path per job.
- `python`, `dbt` and the `trino` driver come from the Airflow image
  (`infra/docker/airflow`).

## Operations

- Webserver: http://localhost:8086 (user `admin` / password `admin`, seeded by
  `airflow-init`).
- Unpause a DAG on first deploy, then let the scheduler pick it up
  (`airflow dags unpause pulsestream_daily` from the webserver container).
- Retries: daily/weekly tasks retry (2x / 1x) with backoff; execution timeouts
  are set per DAG (45 min daily, 90 min weekly) to catch wedged Trino/dbt runs.
