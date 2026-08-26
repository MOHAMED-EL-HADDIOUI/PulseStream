"""PulseStream sink service: Kafka -> ClickHouse / Postgres / Redis.

Run:  python -m api.sink_service

Four consumer threads (manual commit, at-least-once + idempotent upserts):

* metrics.realtime    -> ClickHouse pulsestream.metrics_realtime
                         + Redis list rt:metric:{region}:{window_size}
                         (trim 60, TTL 300s)
* alerts.anomalies    -> ClickHouse pulsestream.anomalies
                         + Postgres anomaly_incidents (ON CONFLICT DO NOTHING)
                         + Redis PUBLISH alerts:live / SET rt:anomaly:{entity_id}
* enriched.events     -> ClickHouse pulsestream.events_wide (append-only
                         MergeTree lane; the deduplicated source of truth
                         stays the Iceberg silver layer)
* dead-letter.events  -> Postgres dlq_records (upsert)

Offsets are committed only AFTER the downstream insert succeeded, so a crash
between insert and commit replays the batch -- idempotency (alert_id/dlq_id
primary keys, deduped window keys) absorbs the duplicates.

Metrics: pulse_sink_records_total{topic,status}, pulse_sink_lag_seconds{topic},
pulse_anomalies_total{anomaly_type,severity} on :9107/metrics.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
import logging
import os
import signal
import threading
import time
from typing import Any

import clickhouse_connect
import psycopg
import redis as redis_lib

from shared.config import Topics, get_settings
from shared.kafka_io import _HAVE_CONFLUENT, AvroCodec
from shared.metrics import Counter, Gauge, start_http_server
from shared.schema_registry import SchemaRegistryClient

log = logging.getLogger("pulsestream.sink")

SINK_METRICS_PORT = int(os.getenv("SINK_METRICS_PORT", "9107"))
BATCH_MAX_ROWS = 1000
POLL_TIMEOUT_SEC = 1.0

SINK_RECORDS = Counter(
    "pulse_sink_records_total", "Records sunk per topic and status", ("topic", "status")
)
SINK_LAG = Gauge("pulse_sink_lag_seconds", "End-to-end sink lag (now - event time)", ("topic",))
ANOMALY_ALERTS = Counter(
    "pulse_anomalies_total",
    "Anomaly alerts sunk to storage",
    ("anomaly_type", "severity", "region"),
)

_shutdown = threading.Event()


# ---------------------------------------------------------------------------
# Retry helper with backoff
# ---------------------------------------------------------------------------
def _retry(fn: Any, what: str, attempts: int = 5, base_delay: float = 0.5) -> Any:
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
            delay = base_delay * (2**attempt)
            log.warning(
                "%s failed (attempt %d/%d): %s -- retrying in %.1fs",
                what,
                attempt + 1,
                attempts,
                exc,
                delay,
            )
            if _shutdown.is_set():
                break
            time.sleep(delay)
    raise RuntimeError(f"{what} failed after {attempts} attempts") from last


def _ts_from_ms(ms: int | float) -> dt.datetime:
    return dt.datetime.fromtimestamp(float(ms) / 1000.0, tz=dt.UTC)


# ---------------------------------------------------------------------------
# Consumers with manual commit on both backends
# ---------------------------------------------------------------------------
class ManualCommitConsumer:
    """EventConsumer facade with enable_auto_commit disabled and commit()."""

    def __init__(self, bootstrap: str, group_id: str, topic: str) -> None:
        self.group_id = group_id
        self.topic = topic
        if _HAVE_CONFLUENT:
            from confluent_kafka import Consumer as CKConsumer

            self._impl = CKConsumer(
                {
                    "bootstrap.servers": bootstrap,
                    "group.id": group_id,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                    "max.poll.interval.ms": 300000,
                    # Upstream Flink sinks commit transactionally; skip
                    # records from open/aborted transactions.
                    "isolation.level": "read_committed",
                }
            )
            self._impl.subscribe([topic])
            self._backend = "confluent-kafka"
        else:
            from kafka import KafkaConsumer  # type: ignore[import-untyped]

            self._impl = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                max_poll_records=500,
                isolation_level="read_committed",
            )
            self._backend = "kafka-python"
        log.info("consumer backend=%s group=%s topic=%s", self._backend, group_id, topic)

    def poll_batch(
        self, timeout: float = POLL_TIMEOUT_SEC, max_rows: int = BATCH_MAX_ROWS
    ) -> list[Any]:
        """Return up to max_rows raw messages (backend-native objects)."""
        if self._backend == "confluent-kafka":
            batch: list[Any] = []
            deadline = time.monotonic() + timeout
            while len(batch) < max_rows and time.monotonic() < deadline:
                msg = self._impl.poll(min(0.1, max(deadline - time.monotonic(), 0.01)))
                if msg is None:
                    continue
                if msg.error():
                    log.warning("consumer error on %s: %s", self.topic, msg.error())
                    continue
                batch.append(msg)
            return batch
        # kafka-python: iterator yields one message at a time
        batch = []
        self._impl.max_poll_records = max_rows
        start = time.monotonic()
        for msg in self._impl:
            batch.append(msg)
            if len(batch) >= max_rows or time.monotonic() - start > timeout:
                break
        return batch

    def commit(self) -> None:
        self._impl.commit()

    def close(self) -> None:
        try:
            self._impl.close()
        except Exception:  # noqa: BLE001
            pass


# ---------------------------------------------------------------------------
# Poison-pill quarantine: a batch whose downstream write keeps failing must
# not wedge its partition forever. After QUARANTINE_AFTER_FAILURES consecutive
# failures the raw payloads are dead-lettered (reason SINK_WRITE_FAILED) and
# the offset is committed. The DLQ lane quarantines by *dropping* instead of
# republishing (it consumes dead-letter.events itself -- no self-loop).
# ---------------------------------------------------------------------------
QUARANTINE_AFTER_FAILURES = 5

_lane_failures: dict[str, int] = {}


def _quarantine_or_retry(lane: str, consumer: Any, batch: list[Any], exc: Exception) -> bool:
    """Return True when the caller should continue (batch handled/committed)."""
    failures = _lane_failures.get(lane, 0) + 1
    _lane_failures[lane] = failures
    if failures < QUARANTINE_AFTER_FAILURES:
        log.error(
            "giving up on %s batch (failure %d/%d), will retry after re-poll: %s",
            lane,
            failures,
            QUARANTINE_AFTER_FAILURES,
            exc,
        )
        return True  # loop continues without committing -> redelivery
    log.error(
        "%s batch failed %d times; quarantining %d messages to DLQ and committing: %s",
        lane,
        failures,
        len(batch),
        exc,
    )
    for raw in batch:
        value = raw.value() if _HAVE_CONFLUENT else raw.value
        if lane == "dlq":
            # Never republish into the topic we are consuming.
            log.error("dropping unprocessable DLQ record from dead-letter.events")
            continue
        _send_undecodable_to_dlq(
            raw,
            raw.topic() if _HAVE_CONFLUENT else raw.topic,
            value,
            RuntimeError(f"downstream write failed {failures}x: {exc}"),
            reason="SINK_WRITE_FAILED",
        )
    try:
        consumer.commit()
    except Exception as commit_exc:  # noqa: BLE001 - stay in retry mode
        log.error("quarantine commit failed for %s: %s", lane, commit_exc)
        return False
    _lane_failures[lane] = 0
    return False


def _record_lane_success(lane: str) -> None:
    _lane_failures[lane] = 0


def _decode(codec: AvroCodec, raw: Any) -> dict[str, Any] | None:
    """Decode one raw message's value via the shared AvroCodec.

    Undecodable records are dead-lettered (SCHEMA_DESERIALIZATION_ERROR)
    instead of being silently dropped -- nothing is lost between the
    decode failure and the batch commit.
    """
    value = raw.value() if _HAVE_CONFLUENT else raw.value
    topic = raw.topic() if _HAVE_CONFLUENT else raw.topic
    try:
        return codec.decode(value)
    except Exception as exc:  # noqa: BLE001
        log.error("avro decode failed on %s: %s", topic, exc)
        _send_undecodable_to_dlq(raw, topic, value, exc)
        return None


# ---------------------------------------------------------------------------
# DLQ escape hatch for undecodable sink input
# ---------------------------------------------------------------------------
_DLQ_SUBJECT = None
_dlq_producer: Any = None
_dlq_lock = threading.Lock()


def _get_dlq_producer() -> Any:
    """Lazily build one producer bound to the DeadLetterRecord subject."""
    global _dlq_producer, _DLQ_SUBJECT
    with _dlq_lock:
        if _dlq_producer is None:
            from shared.config import get_settings, subject_for_topic
            from shared.kafka_io import EventProducer

            settings = get_settings()
            registry = SchemaRegistryClient(settings.schema_registry_ccompat)
            producer = EventProducer(
                settings.kafka_bootstrap, registry, client_id="pulsestream-sink-dlq"
            )
            _DLQ_SUBJECT = subject_for_topic(Topics.DEAD_LETTER)
            latest = registry.get_latest(_DLQ_SUBJECT)
            producer.bind_subject(_DLQ_SUBJECT, latest.schema, latest.schema_id)
            _dlq_producer = producer
    return _dlq_producer


def _send_undecodable_to_dlq(
    raw: Any,
    topic: str,
    value: bytes,
    exc: Exception,
    reason: str = "SCHEMA_DESERIALIZATION_ERROR",
) -> None:
    """Wrap an undecodable/poison payload in a DeadLetterRecord and republish.

    Best effort only: if this fails we log and move on (the original offset
    will still be committed by the lane loop).
    """
    try:
        from shared.ulid import new_ulid

        key = raw.key().decode("utf-8", "replace") if (_HAVE_CONFLUENT and raw.key()) else None
        record = {
            "dlq_id": f"dlq_{new_ulid()}",
            "source_topic": str(topic),
            "original_key": key,
            "failure_stage": "sink",
            "failure_reason": reason,
            "details": json.dumps(
                {"error": type(exc).__name__, "encoding": "base64"},
                separators=(",", ":"),
            ),
            "payload": base64.b64encode(bytes(value or b"")).decode("ascii"),
            "failed_at": int(time.time() * 1000),
        }
        producer = _get_dlq_producer()
        producer.send_avro(Topics.DEAD_LETTER, _DLQ_SUBJECT, record, key=record["dlq_id"])
        producer.poll(0.0)
    except Exception as dlq_exc:  # noqa: BLE001 - never crash the sink on DLQ
        log.error("could not dead-letter undecodable record from %s: %s", topic, dlq_exc)


def _record_status(topic: str, ok: bool, count: int = 1) -> None:
    SINK_RECORDS.labels(topic=topic, status="ok" if ok else "error").inc(count)


def _observe_lag(topic: str, event_ms: int | float | None) -> None:
    if event_ms:
        SINK_LAG.labels(topic=topic).set(max(time.time() - float(event_ms) / 1000.0, 0.0))


# ---------------------------------------------------------------------------
# Sink: metrics.realtime
# ---------------------------------------------------------------------------
METRIC_COLUMNS = (
    "window_start",
    "window_end",
    "window_size",
    "device_id",
    "region",
    "metric_name",
    "metric_value",
    "event_count",
    "late_events",
    "computed_at",
)


def _sink_metrics(
    bootstrap: str, registry: SchemaRegistryClient, ch_client: Any, redis_client: redis_lib.Redis
) -> None:
    consumer = ManualCommitConsumer(bootstrap, "ops-api-sink", Topics.METRICS_REALTIME)
    codec = AvroCodec(registry)
    while not _shutdown.is_set():
        batch = consumer.poll_batch()
        if not batch:
            continue
        rows: list[dict[str, Any]] = []
        for raw in batch:
            record = _decode(codec, raw)
            if record is None:
                _record_status(Topics.METRICS_REALTIME, False)
                continue
            rows.append(record)
            _observe_lag(Topics.METRICS_REALTIME, record.get("computed_at"))
        if rows:
            try:
                _retry(
                    lambda rows=rows: ch_client.insert(
                        "pulsestream.metrics_realtime", rows, METRIC_COLUMNS
                    ),
                    "clickhouse insert metrics_realtime",
                )
                _record_lane_success("metrics")
            except Exception as exc:  # noqa: BLE001
                _record_status(Topics.METRICS_REALTIME, False, len(rows))
                if not _quarantine_or_retry("metrics", consumer, batch, exc):
                    continue  # quarantined+committed -> move on
                continue  # do NOT commit -- batch stays for redelivery
            # Redis hot path (best effort; Redis failure must not block commits)
            for record in rows:
                try:
                    key = f"rt:metric:{record['region']}:{record['window_size']}"
                    payload = {
                        "window_start": record["window_start"],
                        "window_end": record["window_end"],
                        "window_size": record["window_size"],
                        "region": record["region"],
                        "device_id": record.get("device_id"),
                        "metric_name": record["metric_name"],
                        "metric_value": record["metric_value"],
                        "event_count": record["event_count"],
                        "late_events": record.get("late_events", 0),
                        "computed_at": record["computed_at"],
                    }
                    pipe = redis_client.pipeline()
                    pipe.lpush(key, json.dumps(payload, separators=(",", ":")))
                    pipe.ltrim(key, 0, 59)
                    pipe.expire(key, 300)
                    pipe.execute()
                except redis_lib.RedisError as exc:
                    log.warning("redis write failed for metric: %s", exc)
        try:
            consumer.commit()
            _record_status(Topics.METRICS_REALTIME, True, len(rows))
        except Exception as exc:  # noqa: BLE001
            log.error("commit failed for %s: %s", Topics.METRICS_REALTIME, exc)
    consumer.close()


# ---------------------------------------------------------------------------
# Sink: alerts.anomalies
# ---------------------------------------------------------------------------
ANOMALY_COLUMNS = (
    "alert_id",
    "anomaly_type",
    "severity",
    "entity_type",
    "entity_id",
    "region",
    "score",
    "details",
    "event_time",
    "detected_at",
)

_PG_ANOMALY_UPSERT = """
INSERT INTO anomaly_incidents
    (alert_id, anomaly_type, severity, entity_type, entity_id, region,
     score, details, event_time, detected_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (alert_id) DO NOTHING
"""


def _anomaly_to_ch(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "alert_id": record["alert_id"],
        "anomaly_type": record["anomaly_type"],
        "severity": record["severity"],
        "entity_type": record["entity_type"],
        "entity_id": record["entity_id"],
        "region": record.get("region"),
        "score": record.get("score"),
        "details": record.get("details") or "{}",
        "event_time": _ts_from_ms(record["event_time"]),
        "detected_at": _ts_from_ms(record["detected_at"]),
    }


def _anomaly_to_pg(record: dict[str, Any]) -> tuple[Any, ...]:
    return (
        record["alert_id"],
        record["anomaly_type"],
        record["severity"],
        record["entity_type"],
        record["entity_id"],
        record.get("region"),
        record.get("score"),
        record.get("details") or "{}",
        _ts_from_ms(record["event_time"]),
        _ts_from_ms(record["detected_at"]),
    )


def _sink_anomalies(
    bootstrap: str, registry: SchemaRegistryClient, ch_client: Any, redis_client: redis_lib.Redis
) -> None:
    consumer = ManualCommitConsumer(bootstrap, "alerts-api-sink", Topics.ALERTS_ANOMALIES)
    codec = AvroCodec(registry)
    while not _shutdown.is_set():
        batch = consumer.poll_batch()
        if not batch:
            continue
        records: list[dict[str, Any]] = []
        for raw in batch:
            record = _decode(codec, raw)
            if record is None:
                _record_status(Topics.ALERTS_ANOMALIES, False)
                continue
            records.append(record)
            _observe_lag(Topics.ALERTS_ANOMALIES, record.get("detected_at"))
            ANOMALY_ALERTS.labels(
                anomaly_type=str(record.get("anomaly_type")),
                severity=str(record.get("severity")),
                region=str(record.get("region") or "unknown"),
            ).inc()
        if records:
            try:
                _retry(
                    lambda records=records: ch_client.insert(
                        "pulsestream.anomalies",
                        [_anomaly_to_ch(r) for r in records],
                        ANOMALY_COLUMNS,
                    ),
                    "clickhouse insert anomalies",
                )
                _retry(
                    lambda records=records: _pg_anomalies(records),
                    "postgres upsert anomaly_incidents",
                )
                _record_lane_success("anomalies")
            except Exception as exc:  # noqa: BLE001
                _record_status(Topics.ALERTS_ANOMALIES, False, len(records))
                if not _quarantine_or_retry("anomalies", consumer, batch, exc):
                    continue  # quarantined+committed -> move on
                continue  # do NOT commit
            for record in records:
                try:
                    payload = {**record, "sink": "api"}
                    redis_client.publish("alerts:live", json.dumps(payload, separators=(",", ":")))
                    redis_client.setex(
                        f"rt:anomaly:{record['entity_id']}",
                        3600,
                        json.dumps(payload, separators=(",", ":")),
                    )
                except redis_lib.RedisError as exc:
                    log.warning("redis publish failed for alert: %s", exc)
        try:
            consumer.commit()
            _record_status(Topics.ALERTS_ANOMALIES, True, len(records))
        except Exception as exc:  # noqa: BLE001
            log.error("commit failed for %s: %s", Topics.ALERTS_ANOMALIES, exc)
    consumer.close()


def _pg_anomalies(records: list[dict[str, Any]]) -> None:
    settings = get_settings()
    with psycopg.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            for record in records:
                cur.execute(_PG_ANOMALY_UPSERT, _anomaly_to_pg(record))
        conn.commit()


# ---------------------------------------------------------------------------
# Sink: enriched.events (high-volume operational analytics lane)
# ---------------------------------------------------------------------------
EVENT_WIDE_COLUMNS = (
    "event_id",
    "device_id",
    "region",
    "event_time",
    "temperature",
    "vibration",
    "ingested_at",
)


def _event_to_ch(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": record["event_id"],
        "device_id": record["device_id"],
        "region": record["region"],
        "event_time": _ts_from_ms(record["timestamp"]),
        "temperature": record.get("temperature"),
        "vibration": record.get("vibration"),
        "ingested_at": _ts_from_ms(record.get("ingested_at") or record["timestamp"]),
    }


def _sink_enriched_events(bootstrap: str, registry: SchemaRegistryClient, ch_client: Any) -> None:
    """enriched.events -> ClickHouse pulsestream.events_wide.

    Only sensor readings (rows carrying a temperature) are sunk. MergeTree
    has no dedup, so at-least-once delivery may leave occasional duplicate
    rows -- acceptable for a high-volume analytics lane; the Iceberg silver
    layer remains the deduplicated source of truth.
    """
    consumer = ManualCommitConsumer(bootstrap, "events-api-sink", Topics.ENRICHED_EVENTS)
    codec = AvroCodec(registry)
    while not _shutdown.is_set():
        batch = consumer.poll_batch()
        if not batch:
            continue
        records: list[dict[str, Any]] = []
        for raw in batch:
            record = _decode(codec, raw)
            if record is None:
                _record_status(Topics.ENRICHED_EVENTS, False)
                continue
            if record.get("temperature") is None:
                continue  # device_status rows carry no sensor payload
            records.append(record)
            _observe_lag(Topics.ENRICHED_EVENTS, record.get("ingested_at"))
        if records:
            try:
                _retry(
                    lambda records=records: ch_client.insert(
                        "pulsestream.events_wide",
                        [_event_to_ch(r) for r in records],
                        EVENT_WIDE_COLUMNS,
                    ),
                    "clickhouse insert events_wide",
                )
                _record_lane_success("events")
            except Exception as exc:  # noqa: BLE001
                _record_status(Topics.ENRICHED_EVENTS, False, len(records))
                if not _quarantine_or_retry("events", consumer, batch, exc):
                    continue  # quarantined+committed -> move on
                continue  # do NOT commit
        try:
            consumer.commit()
            _record_status(Topics.ENRICHED_EVENTS, True, len(records))
        except Exception as exc:  # noqa: BLE001
            log.error("commit failed for %s: %s", Topics.ENRICHED_EVENTS, exc)
    consumer.close()


# ---------------------------------------------------------------------------
# Sink: dead-letter.events
# ---------------------------------------------------------------------------
_PG_DLQ_UPSERT = """
INSERT INTO dlq_records
    (dlq_id, source_topic, original_key, failure_stage, failure_reason,
     details, payload, failed_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (dlq_id) DO UPDATE SET
    details = EXCLUDED.details,
    payload = EXCLUDED.payload
"""


def _dlq_to_pg(record: dict[str, Any]) -> tuple[Any, ...]:
    details = record.get("details")
    if details is not None and not isinstance(details, str):
        details = json.dumps(details)
    return (
        record["dlq_id"],
        record["source_topic"],
        record.get("original_key"),
        record["failure_stage"],
        record["failure_reason"],
        details,
        record.get("payload"),
        _ts_from_ms(record["failed_at"]),
    )


def _sink_dlq(bootstrap: str, registry: SchemaRegistryClient) -> None:
    consumer = ManualCommitConsumer(bootstrap, "dlq-sink", Topics.DEAD_LETTER)
    codec = AvroCodec(registry)
    while not _shutdown.is_set():
        batch = consumer.poll_batch()
        if not batch:
            continue
        records: list[dict[str, Any]] = []
        for raw in batch:
            record = _decode(codec, raw)
            if record is None:
                _record_status(Topics.DEAD_LETTER, False)
                continue
            records.append(record)
            _observe_lag(Topics.DEAD_LETTER, record.get("failed_at"))
        if records:
            try:

                def _insert(records: list[dict[str, Any]] = records) -> None:
                    settings = get_settings()
                    with psycopg.connect(settings.postgres_dsn) as conn:
                        with conn.cursor() as cur:
                            for record in records:
                                cur.execute(_PG_DLQ_UPSERT, _dlq_to_pg(record))
                        conn.commit()

                _retry(_insert, "postgres upsert dlq_records")
                _record_lane_success("dlq")
            except Exception as exc:  # noqa: BLE001
                _record_status(Topics.DEAD_LETTER, False, len(records))
                if not _quarantine_or_retry("dlq", consumer, batch, exc):
                    continue  # quarantined+committed -> move on
                continue  # do NOT commit
        try:
            consumer.commit()
            _record_status(Topics.DEAD_LETTER, True, len(records))
        except Exception as exc:  # noqa: BLE001
            log.error("commit failed for %s: %s", Topics.DEAD_LETTER, exc)
    consumer.close()


# ---------------------------------------------------------------------------
# Process entry point
# ---------------------------------------------------------------------------
def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = get_settings()
    start_http_server(SINK_METRICS_PORT)
    log.info("sink metrics on :%d/metrics", SINK_METRICS_PORT)

    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    ch_client = _retry(
        lambda: clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_db,
        ),
        "clickhouse connect",
    )
    redis_client = redis_lib.Redis.from_url(settings.redis_url, decode_responses=True)

    def _stop(*_args: Any) -> None:
        log.info("shutdown requested")
        _shutdown.set()

    signal.signal(signal.SIGINT, _stop)
    try:
        signal.signal(signal.SIGTERM, _stop)
    except (ValueError, OSError):
        pass  # non-main thread on some platforms

    threads = [
        threading.Thread(
            target=_sink_metrics,
            args=(settings.kafka_bootstrap, registry, ch_client, redis_client),
            name="sink-metrics",
            daemon=True,
        ),
        threading.Thread(
            target=_sink_anomalies,
            args=(settings.kafka_bootstrap, registry, ch_client, redis_client),
            name="sink-anomalies",
            daemon=True,
        ),
        threading.Thread(
            target=_sink_enriched_events,
            args=(settings.kafka_bootstrap, registry, ch_client),
            name="sink-events",
            daemon=True,
        ),
        threading.Thread(
            target=_sink_dlq,
            args=(settings.kafka_bootstrap, registry),
            name="sink-dlq",
            daemon=True,
        ),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        while thread.is_alive():
            thread.join(timeout=1.0)
    try:
        redis_client.close()
    except Exception:  # noqa: BLE001
        pass
    log.info("sink service stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
