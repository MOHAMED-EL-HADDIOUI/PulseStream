# PulseStream Producers

Simulated source systems feeding the raw ingestion lanes. Three producer
threads share one process, one rate budget and one Prometheus endpoint.

| Producer | Topic | Schema | Kafka key |
|---|---|---|---|
| `sensor_producer` | `raw.events` | Event v1 / v2 (`raw.events-value`) | `device_id` |
| `transaction_producer` | `raw.transactions` | Transaction (`raw.transactions-value`) | `customer_id` |
| `transaction_producer` | `raw.transactions.spark` | JSON mirror of Transaction | `customer_id` |
| `log_producer` | `raw.logs` | LogEntry (`raw.logs-value`) | `service` |

All records follow `docs/DATA_CONTRACTS.md` (ULID ids, epoch-ms timestamps,
Confluent Avro framing).

## Prerequisites

```bash
make up-core        # Kafka, Schema Registry, Postgres, MinIO, ClickHouse, Redis
make topics schemas seed
pip install -r requirements.txt
```

## Run

```bash
python producers/run_all.py                 # PRODUCER_RATE from .env, run forever
python producers/run_all.py --rate 200      # override the global rate
python producers/run_all.py --duration 300  # stop after 5 minutes
python producers/run_all.py --no-anomalies  # disable forced anomaly bursts
make demo                                   # same as run_all.py --rate $PRODUCER_RATE
```

`--rate` is the **combined** events/sec across all three producers, split
70% sensor / 20% transaction / 10% logs. Prometheus metrics are served on
`:9101/metrics` (`pulse_events_total{topic,kind}`, `pulse_producer_up`).

Throughput summary is logged every 30s. SIGINT/SIGTERM shuts everything down
gracefully (flush + join).

## Environment knobs

All read from `.env` (see `.env.example`); `--rate` overrides `PRODUCER_RATE`.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS_HOST` | `localhost:9094` | broker for host-side producers |
| `SCHEMA_REGISTRY_URL_HOST` | `http://localhost:8085` | registry (ccompat API appended) |
| `PRODUCER_RATE` | `200` | combined events/sec |
| `DEVICE_COUNT` | `500` | fallback registry size when Postgres is down |
| `ANOMALY_BURST_EVERY_SEC` | `900` | forced anomaly burst cadence (0 = off, +/-20% jitter) |
| `MALFORMED_RATIO` | `0.002` | broken payloads -> DLQ |
| `SCHEMA_VIOLATION_RATIO` | `0.002` | unknown schema id -> DLQ |
| `DUPLICATE_RATIO` | `0.004` | exact-duplicate re-sends |
| `LATE_EVENT_RATIO` | `0.01` | events 1-10 min in the past |
| `OUT_OF_ORDER_RATIO` | `0.02` | shuffled ordering within small batches |

## What each injection demonstrates

| Kind | How it is injected | Downstream behavior it exercises |
|---|---|---|
| `malformed` | random truncated/garbage bytes via `send_raw` | DLQ `MALFORMED_PAYLOAD` |
| `schema_violation` | valid Confluent framing but fake schema id `999999` | DLQ `SCHEMA_DESERIALIZATION_ERROR` |
| `duplicate` | an earlier record re-sent byte-for-byte (same `event_id`) | keyed-state dedup -> DLQ `DUPLICATE_EVENT` |
| `late` | `timestamp` set 1-10 min in the past | watermark lateness / `WindowMetric.late_events` |
| `out_of_order` | small batches held then shuffled before sending | event-time ordering, allowed out-of-orderness |

Plus two scenario generators:

* **Anomaly bursts** (sensor producer): one device ramps temperature +
  vibration + pressure for 3-5 minutes so the equipment-failure CEP
  (3 consecutive rising 1-min windows) fires `PREDICTED_EQUIPMENT_FAILURE`.
* **Security attack** (log + transaction producers, ~every 10 min): for
  `cust_00042`, the log producer emits 2x `login_failure`, `password_reset`,
  then `login_success` from a new country and signals the shared
  `AttackCoordinator`; the transaction producer then emits one large
  (> $5000) transaction. Together they satisfy the security CEP pattern ->
  `SECURITY_ANOMALY`.

## Schema evolution demo

~10% of sensor records carry the Event-v2 fields (`firmware_version`,
`battery_level`) when v2 is the latest on `raw.events-value`. Because the
registry is in `BACKWARD` mode, v2-shaped records are readable by v1
consumers; the split exercises both reader paths.
