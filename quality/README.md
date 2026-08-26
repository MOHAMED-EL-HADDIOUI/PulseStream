# Data-Quality Platform (`quality/`)

Runs DATA_CONTRACTS-style checks over the lakehouse (Iceberg via Trino) and
Kafka topics, persists results to Postgres (`quality_results` /
`quality_scores`) and exposes Prometheus metrics.

## Check catalog

| Check | Dataset | Evaluator | Threshold | Severity |
|---|---|---|---|---|
| `not_null_event_id` | `iceberg:silver.enriched_events` | Trino SQL `COUNT_IF(event_id IS NULL) = 0` (last 24h) | 0 | failed |
| `not_null_device_id` | `iceberg:silver.enriched_events` | Trino SQL `COUNT_IF(device_id IS NULL) = 0` (last 24h) | 0 | failed |
| `not_null_event_time` | `iceberg:silver.enriched_events` | Trino SQL `COUNT_IF(event_time IS NULL) = 0` (last 24h) | 0 | failed |
| `null_rate_event_id` | `iceberg:silver.enriched_events` | Trino SQL null share | < 0.01 | failed |
| `null_rate_device_id` | `iceberg:silver.enriched_events` | Trino SQL null share | < 0.01 | failed |
| `null_rate_event_time` | `iceberg:silver.enriched_events` | Trino SQL null share | < 0.01 | failed |
| `temperature_in_range` | `iceberg:silver.enriched_events` | Trino SQL share of non-null values outside [-50, 150] | <= 0.001 | failed |
| `humidity_in_range` | `iceberg:silver.enriched_events` | Trino SQL share of non-null values outside [0, 100] | <= 0.001 | failed |
| `duplicate_rate` | `iceberg:silver.enriched_events` | Trino SQL `(count - distinct event_id) / count` (last 24h) | < 0.001 | failed |
| `freshness_max_event_time` | `iceberg:silver.enriched_events` | Trino SQL `MAX(event_time)` vs now | lag <= 900s (15 min) | failed |
| `volume_last_hour` | `iceberg:silver.enriched_events` | Trino SQL row count of last hour | > 0 | warning only |
| `dlq_rate` | `kafka:raw.events` | Kafka AdminClient `list_offsets`: hwm(`dead-letter.events`) / hwm(`raw.events`) | <= 0.005 | failed (degrades to warning if Kafka/client unavailable) |

Notes:

* Rate checks scan the last 24 hours of silver rows to keep queries bounded
  on a growing table; not-null checks share that window.
* Silver `event_time` values are UTC, so freshness compares against UTC now.
* The DLQ check never hard-fails on infrastructure absence: broker down,
  missing topic or missing `confluent_kafka` produces a `warning` result
  with the reason in `details.error`.

## Scoring

Per dataset, every check counts equally:

```
score = (1.0 * passed + 0.5 * warning + 0.0 * failed) / total_checks
```

Scores are recomputed on every suite run and upserted into
`quality_scores(dataset, score, checks_total, checks_passed)`. Every check
result (status, metric, threshold, JSON details) is appended to
`quality_results` under a per-run UUID.

## Metrics (Prometheus, port 9103)

* `pulse_quality_score{dataset}` - gauge, 0..1, set after each run
* `pulse_quality_checks_total{status}` - counter of observed check outcomes

## Running

One-shot (also available via `make quality`):

```sh
python -m quality.run_suite                      # all checks, exit 0
python -m quality.run_suite --strict             # exit 1 on any failed check
python -m quality.run_suite --dataset iceberg:silver.enriched_events
python -m quality.run_suite --trino-url http://localhost:8083
```

Long-running service (compose `quality` profile runs `python -m quality.service`):

```sh
QUALITY_INTERVAL_SEC=300 python -m quality.service
```

The service loops every `QUALITY_INTERVAL_SEC` (default 300), reuses the same
check registry and persistence path, and shuts down cleanly on SIGINT/SIGTERM.

## Dependencies

* Trino reachable at `TRINO_URL_HOST` (host) / `TRINO_URL` (docker) with the
  `iceberg` catalog - see `scripts/bootstrap_iceberg.py`.
* Postgres at `POSTGRES_*` with `quality_results` + `quality_scores` tables
  (created by `scripts/seed_registry.py`).
* Kafka at `KAFKA_BOOTSTRAP_SERVERS_HOST` for the DLQ check (optional).
