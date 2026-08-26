"""Feature extractor: enriched.events -> Redis feature store.

Consumes the ``enriched.events`` topic (consumer group
``quality-feature-extractor``, offset reset ``earliest``), decodes each
record with the Confluent-framed Avro codec against the schema registry,
updates a per-device :class:`models.features.FeatureWindow` and writes the
contract section 8 hash ``feat:device:{device_id}`` to Redis with a 24h TTL.

Metrics (Prometheus, default port 9104, override ``FEATURE_EXTRACTOR_METRICS_PORT``):
    pulse_features_updated_total{topic}      hash writes
    pulse_processing_latency_seconds{topic}  now - event_time histogram
"""

from __future__ import annotations

import logging
import os
import signal
import time
from typing import Any

import redis

from models.features import FeatureWindow
from shared.config import Topics, get_settings
from shared.kafka_io import AvroCodec, EventConsumer
from shared.metrics import Counter, Histogram, start_http_server
from shared.schema_registry import SchemaRegistryClient

log = logging.getLogger("pulsestream.models.extractor")

CONSUMER_GROUP = "quality-feature-extractor"
METRICS_PORT = 9104
FEATURE_TTL_SEC = 24 * 60 * 60  # contract section 7: 24h

features_updated_total = Counter(
    "pulse_features_updated_total", "Device feature hashes written to Redis", ("topic",)
)
processing_latency = Histogram(
    "pulse_processing_latency_seconds", "Event-time to processing latency", ("topic",)
)


class _ShutdownRequested(Exception):
    """Raised from the signal handler to unwind the consume loop."""


def _hash_mapping(features: dict[str, Any]) -> dict[str, str]:
    """Redis hash values must be strings; format numbers compactly."""
    mapping: dict[str, str] = {}
    for key, value in features.items():
        mapping[key] = str(int(value)) if isinstance(value, int) else f"{float(value):.6f}"
    return mapping


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    settings = get_settings()

    try:
        start_http_server(int(os.getenv("FEATURE_EXTRACTOR_METRICS_PORT", str(METRICS_PORT))))
    except OSError as exc:
        log.warning("could not bind metrics port: %s", exc)

    try:
        redis_client = redis.Redis.from_url(settings.redis_url, socket_timeout=5)
        redis_client.ping()
    except Exception as exc:  # noqa: BLE001 - clear message, no stack-trace wall
        log.error("redis unavailable at %s: %s", settings.redis_url, exc)
        raise SystemExit(
            f"feature-extractor: redis unavailable at {settings.redis_url}: {exc}"
        ) from exc

    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    codec = AvroCodec(registry)

    try:
        consumer = EventConsumer(
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=CONSUMER_GROUP,
            topics=[Topics.ENRICHED_EVENTS],
            auto_offset_reset="earliest",
        )
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"feature-extractor: cannot connect to kafka: {exc}") from exc

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("signal %s received - shutting down", signum)
        raise _ShutdownRequested()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    windows: dict[str, FeatureWindow] = {}
    processed = 0
    log.info(
        "feature extractor consuming %s (group=%s, redis=%s)",
        Topics.ENRICHED_EVENTS,
        CONSUMER_GROUP,
        settings.redis_url,
    )
    try:
        for _topic, _key, _headers, payload in consumer.messages(timeout=1.0):
            try:
                record = codec.decode(payload)
            except Exception as exc:  # noqa: BLE001 - skip bad record, keep streaming
                log.warning("decode error: %s", exc)
                continue

            device_id = record.get("device_id")
            ts = record.get("timestamp")
            if not device_id or ts is None:
                continue

            window = windows.get(device_id)
            if window is None:
                window = windows[device_id] = FeatureWindow()
            window.add(
                int(ts),
                temperature=record.get("temperature"),
                vibration=record.get("vibration"),
                status=record.get("status"),
            )
            if processed % 1000 == 0:
                # Bounded memory: drop windows idle > 30 min (Redis hashes
                # carry their own 24h TTL, so eviction here loses nothing).
                cutoff = int(ts) - 30 * 60 * 1000
                stale = [d for d, w in windows.items() if w.last_ts_ms < cutoff]
                for d in stale:
                    del windows[d]

            key = f"feat:device:{device_id}"
            try:
                redis_client.hset(key, mapping=_hash_mapping(window.features()))
                redis_client.expire(key, FEATURE_TTL_SEC)
            except redis.RedisError as exc:
                log.warning("redis write failed for %s: %s", key, exc)
                continue

            features_updated_total.labels(topic=Topics.ENRICHED_EVENTS).inc()
            latency_sec = (time.time() * 1000 - int(ts)) / 1000.0
            if latency_sec >= 0:
                processing_latency.labels(topic=Topics.ENRICHED_EVENTS).observe(latency_sec)

            processed += 1
            if processed % 10000 == 0:
                log.info("processed=%d devices_tracked=%d", processed, len(windows))
    except _ShutdownRequested:
        pass
    finally:
        try:
            consumer.close()
        except Exception:  # noqa: BLE001
            pass
    log.info("feature extractor stopped (processed=%d)", processed)


if __name__ == "__main__":
    main()
