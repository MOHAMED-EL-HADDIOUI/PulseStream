"""Realtime anomaly scorer.

Loads ``models/artifacts/isolation_forest.joblib`` (train first when missing
- the service exits with a clear message instead of a stack trace), consumes
``enriched.events`` with its own consumer group ``ml-scorer``, rebuilds the
contract section 8 features with the same in-memory ``FeatureWindow`` the
extractor uses, scores every event and publishes ``AnomalyAlert`` records
(``anomaly_type=ML_ANOMALY``) to ``alerts.anomalies`` whenever the
normalized score exceeds ``ML_ANOMALY_THRESHOLD`` (env, default 0.75).

The raw ``decision_function`` value is min-max normalized to 0..1 using the
training distribution bounds stored in ``feature_metadata.json``
(``score_bounds``), inverted so that 1.0 = most anomalous.

Severity bands on the normalized score:
    >= 0.95  critical
    >= 0.85  high
    >= 0.75  medium   (default alert threshold)
    else     low

Metrics (Prometheus, default port 9106, override ``ML_SCORER_METRICS_PORT``):
    pulse_ml_scores        histogram of normalized scores
    pulse_ml_alerts_total  alerts published by severity
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time
from pathlib import Path
from typing import Any

from models.features import FeatureWindow, normalize_decision_score
from shared.config import Settings, Topics, get_settings, subject_for_topic
from shared.kafka_io import AvroCodec, EventConsumer, EventProducer
from shared.metrics import Counter, Gauge, Histogram, start_http_server
from shared.schema_registry import SchemaRegistryClient
from shared.ulid import new_ulid

log = logging.getLogger("pulsestream.models.scorer")

CONSUMER_GROUP = "ml-scorer"
METRICS_PORT = 9106
ARTIFACT_DIR = Path(__file__).resolve().parent / "artifacts"
MODEL_PATH = ARTIFACT_DIR / "isolation_forest.joblib"
METADATA_PATH = ARTIFACT_DIR / "feature_metadata.json"
ALERT_SUBJECT = subject_for_topic(Topics.ALERTS_ANOMALIES)  # alerts.anomalies-value

# Evict per-device windows that have not seen an event for this long so the
# scorer's memory stays bounded by *active* devices, not all-time devices.
WINDOW_IDLE_TTL_MS = 30 * 60 * 1000
# Check the artifact mtime this often; a retrained model is picked up live.
MODEL_RELOAD_CHECK_EVERY = 5000

ml_scores = Histogram(
    "pulse_ml_scores",
    "Normalized ML anomaly scores (1 = most anomalous)",
    ("model",),
    buckets=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 0.99),
)
ml_alerts_total = Counter("pulse_ml_alerts_total", "ML_ANOMALY alerts published", ("severity",))
ml_alert_rate = Gauge(
    "pulse_ml_alert_rate",
    "Fraction of recently scored events that produced alerts (self-check: "
    "a rate near 1 means threshold/drift trouble)",
    (),
)


class _ShutdownRequested(Exception):
    """Raised from the signal handler to unwind the consume loop."""


def severity_for_score(score: float) -> str:
    """Map a normalized score to the contract severity levels."""
    if score >= 0.95:
        return "critical"
    if score >= 0.85:
        return "high"
    if score >= 0.75:
        return "medium"
    return "low"


def load_model() -> tuple[object, dict, float, float]:
    """Load model + metadata; exit with a clear message when artifacts miss."""
    if not MODEL_PATH.exists():
        raise SystemExit(
            f"model artifact not found: {MODEL_PATH}\ntrain it first:  python -m models.train"
        )
    import joblib

    model = joblib.load(MODEL_PATH)

    metadata: dict = {}
    if METADATA_PATH.exists():
        metadata = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    bounds = metadata.get("score_bounds") or {}
    low = float(bounds.get("low", -0.5))
    high = float(bounds.get("high", 0.5))
    if high <= low:
        log.warning("metadata score_bounds invalid (%s..%s); using defaults", low, high)
        low, high = -0.5, 0.5
    return model, metadata, low, high


def _evict_idle_windows(windows: dict[str, FeatureWindow], now_ms: int) -> None:
    """Drop windows idle beyond WINDOW_IDLE_TTL_MS (bounded memory)."""
    stale = [
        device_id for device_id, w in windows.items() if now_ms - w.last_ts_ms > WINDOW_IDLE_TTL_MS
    ]
    for device_id in stale:
        del windows[device_id]
    if stale:
        log.info("evicted %d idle device windows (%d active)", len(stale), len(windows))


def build_alert(
    device_id: str,
    region: str | None,
    score: float,
    decision: float,
    features: dict,
    event_ts_ms: int,
    threshold: float,
) -> dict:
    """Assemble the AnomalyAlert Avro record for alerts.anomalies."""
    return {
        "alert_id": f"alr_{new_ulid()}",
        "anomaly_type": "ML_ANOMALY",
        "severity": severity_for_score(score),
        "entity_type": "device",
        "entity_id": device_id,
        "region": region,
        "score": score,
        "details": json.dumps(
            {
                "model": "IsolationForest",
                "decision_value": decision,
                "threshold": threshold,
                "features": {k: v for k, v in features.items() if k != "updated_at"},
            },
            separators=(",", ":"),
        ),
        "event_time": event_ts_ms,
        "detected_at": int(time.time() * 1000),
    }


def _prepare_producer(settings: Settings, registry: SchemaRegistryClient) -> EventProducer:
    producer = EventProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        registry=registry,
        client_id="ml-scorer",
    )
    latest = registry.get_latest(ALERT_SUBJECT)
    producer.bind_subject(ALERT_SUBJECT, latest.schema, latest.schema_id)
    return producer


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    settings = get_settings()

    try:
        threshold = float(os.getenv("ML_ANOMALY_THRESHOLD", "0.75"))
    except ValueError:
        log.warning("invalid ML_ANOMALY_THRESHOLD; defaulting to 0.75")
        threshold = 0.75

    try:
        start_http_server(int(os.getenv("ML_SCORER_METRICS_PORT", str(METRICS_PORT))))
    except OSError as exc:
        log.warning("could not bind metrics port: %s", exc)

    model: Any
    model, _metadata, low, high = load_model()
    # Hot-reload support: retrain (weekly DAG) overwrites the artifact; the
    # scorer notices the new mtime and swaps models without a restart.
    model_mtime = MODEL_PATH.stat().st_mtime

    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    codec = AvroCodec(registry)
    try:
        producer = _prepare_producer(settings, registry)
    except Exception as exc:  # noqa: BLE001 - clear message, no stack-trace wall
        raise SystemExit(f"ml-scorer: cannot prepare producer (kafka/registry): {exc}") from exc

    try:
        consumer = EventConsumer(
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=CONSUMER_GROUP,
            topics=[Topics.ENRICHED_EVENTS],
            auto_offset_reset="earliest",
        )
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"ml-scorer: cannot connect to kafka: {exc}") from exc

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("signal %s received - shutting down", signum)
        raise _ShutdownRequested()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    windows: dict[str, FeatureWindow] = {}
    scored = 0
    alerted = 0
    window_start_scored = 0  # rolling-window counters for the alert-rate gauge
    window_start_alerted = 0
    ALERT_RATE_WINDOW = 10_000
    ALERT_RATE_WARN = 0.5
    log.info(
        "ml scorer consuming %s (group=%s, threshold=%.3f, bounds=%.3f..%.3f)",
        Topics.ENRICHED_EVENTS,
        CONSUMER_GROUP,
        threshold,
        low,
        high,
    )
    try:
        for _topic, _key, _headers, payload in consumer.messages(timeout=1.0):
            try:
                record = codec.decode(payload)
            except Exception as exc:  # noqa: BLE001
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
            if scored % 1000 == 0:
                _evict_idle_windows(windows, int(ts))

            # Hot-reload the model when the weekly retrain overwrites it.
            if scored % MODEL_RELOAD_CHECK_EVERY == 0 and MODEL_PATH.exists():
                new_mtime = MODEL_PATH.stat().st_mtime
                if new_mtime != model_mtime:
                    log.info("model artifact changed on disk; reloading")
                    try:
                        model, _metadata, low, high = load_model()
                        model_mtime = new_mtime
                    except Exception as exc:  # noqa: BLE001 - keep old model
                        log.error("model reload failed; keeping previous model: %s", exc)

            features = window.features()
            decision = float(model.decision_function([window.vector()])[0])
            score = normalize_decision_score(decision, low, high)
            ml_scores.labels(model="isolation_forest").observe(score)
            scored += 1

            if score > threshold:
                alert = build_alert(
                    device_id=str(device_id),
                    region=record.get("region"),
                    score=score,
                    decision=decision,
                    features=features,
                    event_ts_ms=int(ts),
                    threshold=threshold,
                )
                try:
                    producer.send_avro(
                        Topics.ALERTS_ANOMALIES, ALERT_SUBJECT, alert, key=str(device_id)
                    )
                    producer.poll(0.0)
                    ml_alerts_total.labels(severity=alert["severity"]).inc()
                    alerted += 1
                    log.info(
                        "alert device=%s severity=%s score=%.3f",
                        device_id,
                        alert["severity"],
                        score,
                    )
                except Exception as exc:  # noqa: BLE001
                    log.warning("alert publish failed for %s: %s", device_id, exc)

            if scored % ALERT_RATE_WINDOW == 0:
                rate = (alerted - window_start_alerted) / max(scored - window_start_scored, 1)
                ml_alert_rate.labels().set(round(rate, 4))
                if rate > ALERT_RATE_WARN:
                    log.warning(
                        "ml alert rate %.1f%% over last %d events exceeds %.0f%% -- "
                        "check threshold (%.2f) or feature drift",
                        rate * 100,
                        ALERT_RATE_WINDOW,
                        ALERT_RATE_WARN * 100,
                        threshold,
                    )
                window_start_scored = scored
                window_start_alerted = alerted

            if scored % 10000 == 0:
                log.info("scored=%d alerted=%d devices=%d", scored, alerted, len(windows))
    except _ShutdownRequested:
        pass
    finally:
        try:
            producer.flush(timeout=5.0)
        except Exception:  # noqa: BLE001
            pass
        try:
            consumer.close()
        except Exception:  # noqa: BLE001
            pass
    log.info("ml scorer stopped (scored=%d alerted=%d)", scored, alerted)


if __name__ == "__main__":
    main()
