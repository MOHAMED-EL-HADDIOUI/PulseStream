# PulseStream — dbt project (gold layer)

dbt-core + dbt-trino. Models run through Trino against the `iceberg` catalog
(JDBC catalog backed by PostgreSQL, warehouse on MinIO) and federate into
`postgres.public.anomaly_incidents` for anomaly rollups. dbt owns the
`iceberg.gold` schema (dbt creates it on first run).

## Prerequisites

```bash
pip install dbt-core dbt-trino
```

No external packages are used (`dbt_utils` etc. intentionally avoided), so
`dbt deps` is a no-op and there is no `packages.yml`.

## Configuration

The profile lives in `dbt/profiles.yml` (profile `pulsestream`, target `dev`):

| Setting | Value |
|---|---|
| host | env `TRINO_HOST`, default `trino` (compose service name) |
| port | 8080 |
| user | env `TRINO_USER`, default `pulse` |
| catalog | `iceberg` |
| schema | `gold` |
| threads | 1 |

When running from outside the compose network, set `TRINO_HOST` to the
reachable Trino endpoint (e.g. `localhost`).

## Run instructions

```bash
cd dbt

# Parse + verify without a warehouse
dbt parse --profiles-dir .

# Full build: sources -> staging -> gold, with tests
dbt deps --profiles-dir .          # no-op: no external packages
dbt build --profiles-dir .         # seed/test-free: runs models + tests

# Common single-model invocations
dbt run --profiles-dir . -s gold.daily_revenue
dbt test --profiles-dir .
```

Note: sources in `postgres.public` require the Trino server to have the
`postgres` connector configured (federated cross-catalog queries use fully
qualified `catalog.schema.table` names in the models).

## How Airflow invokes it

The `daily_gold` DAG runs after the Spark/Flink batch compaction DAG and
executes (LocalExecutor shells out to the compose network, same pattern as
`make run-spark`):

```bash
docker compose -f infra/docker/docker-compose.yml --profile core --profile streaming \
    exec airflow-worker bash -lc \
    "cd /opt/pulsestream/dbt && dbt deps --profiles-dir . && dbt build --profiles-dir ."
```

A lineage edge `dbt:pulsestream_dbt` -> `iceberg:gold.*` is registered by the
seed script so `/v1/lineage/trace` shows gold models as downstream of silver.

## Model DAG

```text
                    iceberg.silver.enriched_events        postgres.public.anomaly_incidents
 (sources)                  |                                        |
                            v                                        |
                    stg_enriched_events (view)                       |
                       /            \                                |
                      v              v                               v
        device_metrics_hourly   region_metrics_hourly   anomaly_summary_daily
             (table, gold)       (table, gold, fed)        (table, gold, fed)

                    iceberg.silver.transactions     postgres.public.anomaly_incidents
                            |                                    |
                            v                                    |
                    stg_transactions (view)                      |
                            \                                    |
                             v                                   v
                          daily_revenue (table, gold) -- joins FRAUD_SUSPECT incidents
```

| Model | Materialization | Source |
|---|---|---|
| `stg_enriched_events` | view | `iceberg.silver.enriched_events` |
| `stg_transactions` | view | `iceberg.silver.transactions` |
| `device_metrics_hourly` | table (gold) | `stg_enriched_events` |
| `region_metrics_hourly` | table (gold) | `stg_enriched_events` + federated `postgres.public.anomaly_incidents` |
| `anomaly_summary_daily` | table (gold) | federated `postgres.public.anomaly_incidents` |
| `daily_revenue` | table (gold) | `stg_transactions` + federated `postgres.public.anomaly_incidents` (FRAUD_SUSPECT only) |

Column contracts for all gold tables are in
`docs/DATA_CONTRACTS.md` section 5 and mirrored with descriptions + tests in
`models/gold/schema.yml` and `models/staging/schema.yml`.

## Tests

- `not_null` on all key/measure columns of every model.
- `unique` on `event_id` / `transaction_id` in staging (dedup guards).
- `accepted_values` on `region` (device_metrics_hourly), `status`
  (stg_transactions), `anomaly_type` and `severity` (anomaly_summary_daily)
  per the data contracts enumerations.
