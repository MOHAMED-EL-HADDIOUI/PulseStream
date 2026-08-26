# PulseStream API + Sink Service

Realtime API (FastAPI, port **8002**), REST ingestion source (port **8090**)
and the Kafka sink that feeds ClickHouse / Postgres / Redis. All contracts
follow `docs/DATA_CONTRACTS.md` (sections 6, 7, 9, 11, 12, 13).

## Run

```bash
# Realtime API (host mode, needs .env and running infra)
uvicorn api.main:app --host 0.0.0.0 --port 8002

# Sink service (Kafka -> ClickHouse / Postgres / Redis)
python -m api.sink_service

# REST ingestion source
uvicorn api.ingest:app --host 0.0.0.0 --port 8090
```

Prometheus metrics: API on `:9102/metrics`, sink on `:9107/metrics`
(`pulse_api_requests_total`, `pulse_api_latency_seconds`,
`pulse_sink_records_total{topic,status}`, `pulse_sink_lag_seconds{topic}`).

## Endpoints (DATA_CONTRACTS.md section 9)

| Method & path | Auth | Description |
|---|---|---|
| `POST /auth/token` | -- | form-encoded username/password -> `{access_token, token_type}` |
| `GET /health` | -- | service + dependency health (kafka, postgres, clickhouse, redis) |
| `GET /v1/overview` | viewer | events/sec, active devices, open anomalies, quality score, kafka lag |
| `GET /v1/metrics/realtime?region=&window=5s&limit=60` | viewer | last windows from Redis (ClickHouse fallback) |
| `GET /v1/metrics/device/{device_id}?window=5m&limit=120` | viewer | per-device series (ClickHouse) |
| `GET /v1/anomalies?since=&type=&severity=&limit=&offset=` | viewer | Postgres `anomaly_incidents` (paginated) |
| `GET /v1/anomalies/live` | viewer | SSE live feed (Redis pubsub `alerts:live`) |
| `GET /v1/dlq?stage=&reason=&limit=&offset=` | operator | dead-letter records (Postgres `dlq_records`) |
| `POST /v1/dlq/{dlq_id}/reprocess` | admin | republish original payload to source topic |
| `GET /v1/quality/scores` | viewer | dataset scores |
| `GET /v1/quality/runs?dataset=&limit=` | viewer | check history |
| `GET /v1/lineage/trace?node=dbt:gold.daily_revenue` | viewer | recursive upstream graph |
| `GET /v1/lineage/graph` | viewer | full edge list |
| `GET /v1/iceberg/snapshots?table=silver.enriched_events` | viewer | snapshot list via Trino |
| `GET /v1/iceberg/query?sql=...` | operator | read-only SQL through Trino (LIMIT 1000 enforced) |
| `WS /v1/ws/stream?token=<jwt>` | viewer | WebSocket: 2s metrics ticks + alert pushes |
| `POST /ingest/event` (port 8090) | -- | REST ingestion -> `raw.events` (or chosen raw topic) |

## Auth flow

OAuth2 password flow; JWT (HS256) signed with `API_JWT_SECRET`. All `/v1/*`
routes need an `Authorization` header carrying the JWT bearer token.

Demo users (seeded by `scripts/seed_registry.py`):
`admin/pulse-admin`, `operator/pulse-operator`, `viewer/pulse-viewer`.
Role hierarchy: `admin > operator > viewer` (JWT claim `role`).

```bash
# 1. Get a token
TOKEN=*** -s -X POST http://localhost:8002/auth/token \
  -d "grant_type=password&username=admin&password=pulse-admin" \
  | python -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

# 2. Call the API
curl -H "Authorization: Bearer $TOKEN" http://localhost:8002/v1/overview
curl -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8002/v1/metrics/realtime?region=CASA-01&window=5s&limit=60"

# 3. SSE live alerts (use -N to stream)
curl -N -H "Authorization: Bearer $TOKEN" http://localhost:8002/v1/anomalies/live

# 4. WebSocket (token goes in the query string)
wscat -c "ws://localhost:8002/v1/ws/stream?token=$TOKEN"

# 5. Reprocess a dead-letter record (admin only)
curl -X POST -H "Authorization: Bearer $TOKEN" \
  http://localhost:8002/v1/dlq/dlq_XXXX/reprocess

# 6. Ingest an event via the REST source (port 8090, no auth)
curl -X POST http://localhost:8090/ingest/event \
  -H "Content-Type: application/json" \
  -d '{"topic": "raw.events", "event": {"event_type": "sensor_reading",
       "device_id": "device_0001", "temperature": 21.5}}'
```

## Sink semantics (`api/sink_service.py`)

Four consumer threads, all with `enable.auto.commit` disabled and **manual
commit after a successful insert** (at-least-once):

| Topic | Consumer group | Sinks |
|---|---|---|
| `metrics.realtime` | `ops-api-sink` | ClickHouse `pulsestream.metrics_realtime` + Redis `rt:metric:{region}:{window_size}` (ltrim 60, TTL 300s) |
| `alerts.anomalies` | `alerts-api-sink` | ClickHouse `pulsestream.anomalies` + Postgres `anomaly_incidents` (`ON CONFLICT DO NOTHING`) + Redis `PUBLISH alerts:live` / `SET rt:anomaly:{entity_id}` (TTL 1h) |
| `enriched.events` | `events-api-sink` | ClickHouse `pulsestream.events_wide` (append-only analytics lane; Iceberg silver stays the deduped source of truth) |
| `dead-letter.events` | `dlq-sink` | Postgres `dlq_records` (upsert by `dlq_id`) |

- Records are Avro-decoded through the shared `AvroCodec` + Schema Registry.
- ClickHouse/Postgres inserts are retried with exponential backoff; if the
  budget is exhausted the batch is **not committed** and will be re-delivered.
  Duplicates are absorbed by idempotent writes (primary keys `alert_id` /
  `dlq_id`, append-safe window rows).
- Redis writes are best-effort (hot path only) and never block commits.
- Batches flush at 1000 rows or ~1s poll cycles; batches are polled with a
  1s timeout.
