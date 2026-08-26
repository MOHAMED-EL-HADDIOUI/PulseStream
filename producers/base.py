"""Shared plumbing for the PulseStream producers.

This module centralizes everything the three producer threads need so the
producer modules themselves stay focused on simulation logic:

* settings access (``shared.config.Settings``)
* ``EventProducer`` construction and subject binding against the Schema
  Registry (latest version of ``<topic>-value``)
* a token-bucket rate limiter that splits ``settings.producer_rate`` across
  the producer threads
* Prometheus metrics (``pulse_events_total{topic,kind}``) served on :9101
  via ``shared.metrics``
* the ``AttackCoordinator`` that choreographs the security-anomaly demo
  between the log and transaction producers (same process, no IPC)
* signal handling and crash-guarded thread entry points

All wire formats, topic names and id conventions follow
docs/DATA_CONTRACTS.md.
"""

from __future__ import annotations

import logging
import os
import signal
import struct
import threading
import time
from collections import defaultdict
from collections.abc import Callable

from shared.config import Settings, subject_for_topic
from shared.kafka_io import EventProducer
from shared.metrics import Counter, Gauge, start_http_server
from shared.schema_registry import RegisteredSchema, SchemaRegistryClient

log = logging.getLogger("pulsestream.producers.base")


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
EVENT_KINDS = (
    "normal",
    "malformed",
    "schema_violation",
    "duplicate",
    "late",
    "out_of_order",
)

EVENTS_TOTAL = Counter(
    "pulse_events_total",
    "Events produced by the PulseStream producers, per topic and kind.",
    ("topic", "kind"),
)
PRODUCER_UP = Gauge(
    "pulse_producer_up",
    "1 while a producer thread is running, 0 otherwise.",
    ("producer",),
)

_COUNTS_LOCK = threading.Lock()
_COUNTS: dict[tuple[str, str], float] = defaultdict(float)


def record_event(topic: str, kind: str, amount: float = 1.0) -> None:
    """Count one produced event in Prometheus and in the local summary map."""
    EVENTS_TOTAL.labels(topic=topic, kind=kind).inc(amount)
    with _COUNTS_LOCK:
        _COUNTS[(topic, kind)] += amount


def snapshot_counts() -> dict[tuple[str, str], float]:
    """Copy of the per-(topic, kind) counters for throughput summaries."""
    with _COUNTS_LOCK:
        return dict(_COUNTS)


METRICS_PORT = 9101


def start_metrics_server(port: int = METRICS_PORT) -> None:
    """Serve Prometheus /metrics for the producer group (host-side service)."""
    start_http_server(port)
    log.info("prometheus metrics available on :%d/metrics", port)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def now_ms() -> int:
    """Current wall-clock time as epoch milliseconds (UTC)."""
    return int(time.time() * 1000)


def env_float(name: str, default: float) -> float:
    """Read a float from the environment with a fallback default."""
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        log.warning("invalid float for %s=%r; using default %s", name, raw, default)
        return default


# ---------------------------------------------------------------------------
# Rate limiting
# ---------------------------------------------------------------------------
# Share of settings.producer_rate granted to each producer thread. The sensor
# lane dominates, matching a real IoT fleet; transactions and logs follow.
RATE_SHARES: dict[str, float] = {
    "sensor": 0.70,
    "transaction": 0.20,
    "logs": 0.10,
}


class TokenBucket:
    """Thread-safe token bucket used as a smooth rate limiter.

    ``wait()`` blocks until the requested tokens are available (or the
    timeout elapses), refilling at ``rate_per_sec`` up to ``burst`` tokens.
    """

    def __init__(self, rate_per_sec: float, burst: float | None = None) -> None:
        self.rate = max(float(rate_per_sec), 0.0)
        self.capacity = float(burst) if burst is not None else max(self.rate, 1.0)
        self._tokens = self.capacity
        self._stamp = time.monotonic()
        self._lock = threading.Lock()

    def _refill_locked(self) -> None:
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._stamp) * self.rate)
        self._stamp = now

    def wait(self, tokens: float = 1.0, timeout: float | None = None) -> bool:
        """Consume ``tokens``, blocking up to ``timeout`` seconds.

        Returns True when the tokens were consumed, False on timeout.
        Sleeps in small increments so callers can poll a stop event.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._lock:
                self._refill_locked()
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return True
                deficit = tokens - self._tokens
                sleep_for = (deficit / self.rate) if self.rate > 0 else 0.05
            sleep_for = min(max(sleep_for, 0.001), 0.1)
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                sleep_for = min(sleep_for, remaining)
            time.sleep(sleep_for)


def make_rate_limiter(settings: Settings, producer: str) -> TokenBucket:
    """Build the token bucket for one producer's slice of the global rate."""
    share = RATE_SHARES.get(producer, 0.1)
    rate = max(settings.producer_rate * share, 0.1)
    return TokenBucket(rate_per_sec=rate, burst=max(rate, 5.0))


# ---------------------------------------------------------------------------
# Producer construction / schema binding
# ---------------------------------------------------------------------------
# Unregistered schema id used by the schema_violation chaos injection. It is
# deliberately far outside any realistic registry id range.
FAKE_SCHEMA_ID = 999999


def make_producer(settings: Settings, client_id: str) -> EventProducer:
    """Create an EventProducer wired to the Confluent-compatible registry."""
    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    return EventProducer(settings.kafka_bootstrap, registry=registry, client_id=client_id)


def bind_topic(producer: EventProducer, topic: str) -> RegisteredSchema:
    """Bind the registry's latest schema for ``<topic>-value`` into the producer.

    Returns the registered schema so callers can inspect it (e.g. to detect
    whether Event-v2 fields are live on the subject).
    """
    if producer.codec is None:
        raise RuntimeError("the `avro` package is required to bind Avro subjects")
    subject = subject_for_topic(topic)
    latest = producer.codec.registry.get_latest(subject)
    producer.bind_subject(subject, latest.schema, latest.schema_id)
    log.info(
        "bound subject %s (version=%d schema_id=%d) for topic %s",
        subject,
        latest.version,
        latest.schema_id,
        topic,
    )
    return latest


def encode_payload(
    producer: EventProducer, schema_id: int, schema_json: str, record: dict
) -> bytes:
    """Confluent-framed Avro bytes for a record (magic byte + schema id)."""
    if producer.codec is None:
        raise RuntimeError("the `avro` package is required to encode Avro payloads")
    return producer.codec.encode(schema_id, schema_json, record)


def with_fake_schema_id(payload: bytes, schema_id: int = FAKE_SCHEMA_ID) -> bytes:
    """Keep valid Confluent framing but swap in an unknown schema id.

    Consumers fetch id ``999999`` from the registry, fail, and route the
    record to the DLQ as SCHEMA_DESERIALIZATION_ERROR.
    """
    if len(payload) < 5:
        raise ValueError("payload too short for Confluent framing")
    return payload[:1] + struct.pack(">I", schema_id) + payload[5:]


# ---------------------------------------------------------------------------
# Coordinated security-attack demo
# ---------------------------------------------------------------------------
# Customer that plays the victim in the security CEP demo. The log producer
# runs the auth side (failed logins -> password reset -> login from a new
# country) and the transaction producer emits the large transaction that
# completes the pattern. Both must agree on the window and the country, so
# they share this in-process coordinator instead of using IPC.
ATTACK_CUSTOMER_ID = "cust_00042"


class AttackCoordinator:
    """In-process handoff between the log and transaction producers."""

    def __init__(self) -> None:
        self._signal = threading.Event()
        self._lock = threading.Lock()
        self.window_start_ms = 0
        self.country = "RU"

    def begin_attack(self, country: str) -> int:
        """Called by the log producer once the auth sequence has played out."""
        with self._lock:
            self.country = country
            self.window_start_ms = now_ms()
        self._signal.set()
        return self.window_start_ms

    def consume_attack(self) -> tuple[int, str] | None:
        """Called by the transaction producer; returns (window_start_ms, country).

        Returns None when no attack is pending. Consuming clears the signal
        so the large transaction is emitted exactly once per attack window.
        """
        with self._lock:
            if not self._signal.is_set():
                return None
            self._signal.clear()
            return self.window_start_ms, self.country


# Module-level singleton: both producer threads import the same instance.
ATTACK_COORDINATOR = AttackCoordinator()


# ---------------------------------------------------------------------------
# Lifecycle helpers
# ---------------------------------------------------------------------------
def install_signal_handlers(stop_event: threading.Event) -> None:
    """Turn SIGINT/SIGTERM into a stop-event set for graceful shutdown."""

    def _handler(signum: int, _frame: object) -> None:
        log.info("received signal %d; initiating graceful shutdown", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handler)
    try:
        signal.signal(signal.SIGTERM, _handler)
    except (ValueError, OSError):  # SIGTERM is unavailable on some platforms
        pass


def run_guarded(
    name: str,
    fn: Callable[..., None],
    settings: Settings,
    stop_event: threading.Event,
    **kwargs: object,
) -> None:
    """Thread entry point: tracks the up-gauge and fails fast on a crash.

    A crashing producer sets the shared stop event so run_all shuts the whole
    group down instead of silently producing partial traffic.
    """
    PRODUCER_UP.labels(producer=name).set(1)
    try:
        fn(settings, stop_event, **kwargs)
    except Exception:  # noqa: BLE001 - crash reporting is the point here
        log.exception("producer thread %s crashed; stopping all producers", name)
        stop_event.set()
    finally:
        PRODUCER_UP.labels(producer=name).set(0)
