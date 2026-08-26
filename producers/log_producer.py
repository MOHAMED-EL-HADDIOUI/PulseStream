"""Log producer: raw.logs (Avro, LogEntry-v1).

Simulates the application log stream of the platform's own services:

* background noise across auth / api / payment / gateway / worker
  - api: INFO request lines with latency_ms
  - auth: login success/token events with country
  - payment: processing events carrying the transaction amount
  - gateway / worker: routine INFO plus occasional WARN/ERROR
* occasional ERROR spikes (one service spews errors for a few seconds)
* the coordinated security attack for user ``cust_00042`` roughly every
  10 minutes: 2x login_failure, password_reset, then login_success from a
  NEW country; once the sequence is complete the producer signals
  ``base.ATTACK_COORDINATOR`` so the transaction producer emits the large
  transaction that completes the security CEP pattern.

Kafka key = service name (per-entity ordering contract for raw.logs).
"""

from __future__ import annotations

import logging
import random
import threading
import time

from producers import base
from shared.config import Settings, Topics
from shared.ulid import new_ulid

log = logging.getLogger("pulsestream.producers.log_producer")

TOPIC = Topics.RAW_LOGS
SUBJECT = f"{TOPIC}-value"

SERVICES = ("auth", "api", "payment", "gateway", "worker")

# Normal traffic country pool; the attack intentionally uses a country that
# never appears here so the "login from new country" CEP step stands out.
NORMAL_COUNTRIES = ("MA", "FR", "ES", "DE", "US", "AE", "BR", "IN")
ATTACK_COUNTRIES = ("RU", "CN", "KP", "IR")

# Attack pacing (the transaction producer reacts via the coordinator).
ATTACK_EVERY_SEC = 600.0

# ERROR spike pacing.
ERROR_SPIKE_EVERY_SEC = 240.0
ERROR_SPIKE_DURATION_SEC = (4.0, 10.0)

# Probability a single background record is an ERROR outside of spikes.
BACKGROUND_ERROR_PROB = 0.01

API_PATHS = (
    "GET /v1/metrics/realtime",
    "GET /v1/anomalies",
    "GET /v1/devices",
    "GET /v1/quality/scores",
    "POST /v1/events",
    "GET /health",
    "GET /v1/dlq",
    "GET /v1/lineage/trace",
)

WORKER_JOBS = (
    "quality_suite",
    "iceberg_compaction",
    "feature_refresh",
    "dlq_reprocess",
    "gold_daily",
)

GATEWAY_MESSAGES = (
    ("INFO", "upstream connect ok"),
    ("INFO", "request routed to api"),
    ("WARN", "upstream slow response"),
    ("WARN", "retrying request to payment"),
)


# ---------------------------------------------------------------------------
# Background noise builders
# ---------------------------------------------------------------------------
def _background_record(rng: random.Random, ts_ms: int, forced_error: bool = False) -> dict:
    """One routine LogEntry; ``forced_error`` makes it an ERROR spike record."""
    service = rng.choice(SERVICES)
    level = "ERROR" if forced_error else "INFO"
    message = ""
    user_id: str | None = None
    country: str | None = None
    amount: float | None = None
    latency_ms: int | None = None

    if service == "api":
        path = rng.choice(API_PATHS)
        latency_ms = int(max(1.0, rng.lognormvariate(4.0, 0.8)))
        if forced_error:
            level = "ERROR"
            message = f"{path} 500 internal server error"
            latency_ms = int(latency_ms * 4)
        elif rng.random() < BACKGROUND_ERROR_PROB:
            level = "ERROR"
            message = f"{path} 502 upstream unavailable"
        elif rng.random() < 0.05:
            level = "WARN"
            message = f"{path} 429 rate limited"
        else:
            message = f"{path} 200"
    elif service == "auth":
        user_id = f"user_{rng.randint(1, 5000):05d}"
        country = rng.choice(NORMAL_COUNTRIES)
        roll = rng.random()
        if forced_error or roll < BACKGROUND_ERROR_PROB:
            level = "ERROR"
            message = f"login_failure for {user_id}: invalid credentials"
        elif roll < 0.10:
            level = "WARN"
            message = f"login_failure for {user_id}: bad password"
        else:
            message = f"login_success for {user_id}; token issued"
    elif service == "payment":
        user_id = f"user_{rng.randint(1, 5000):05d}"
        amount = round(rng.lognormvariate(3.5, 1.1), 2)
        if forced_error or rng.random() < BACKGROUND_ERROR_PROB:
            level = "ERROR"
            message = f"payment declined for {user_id}: insufficient funds"
        elif rng.random() < 0.05:
            level = "WARN"
            message = f"payment retry for {user_id}: gateway timeout"
        else:
            message = f"payment processed for {user_id}"
    elif service == "gateway":
        level, message = rng.choice(GATEWAY_MESSAGES)
        if forced_error:
            level = "ERROR"
            message = "upstream connection refused"
        elif rng.random() < BACKGROUND_ERROR_PROB:
            level = "ERROR"
            message = "circuit breaker open for payment"
    else:  # worker
        job = rng.choice(WORKER_JOBS)
        if forced_error or rng.random() < BACKGROUND_ERROR_PROB:
            level = "ERROR"
            message = f"job {job} failed: task exception"
        elif rng.random() < 0.03:
            level = "WARN"
            message = f"job {job} slow: exceeded expected duration"
        else:
            message = f"job {job} completed"

    return {
        "log_id": f"log_{new_ulid()}",
        "service": service,
        "level": level,
        "message": message,
        "user_id": user_id,
        "country": country,
        "amount": amount,
        "latency_ms": latency_ms,
        "timestamp": ts_ms,
    }


# ---------------------------------------------------------------------------
# Attack sequence
# ---------------------------------------------------------------------------
def _attack_record(level: str, message: str, ts_ms: int, country: str | None = None) -> dict:
    """One auth LogEntry for the attack victim."""
    return {
        "log_id": f"log_{new_ulid()}",
        "service": "auth",
        "level": level,
        "message": message,
        "user_id": base.ATTACK_CUSTOMER_ID,
        "country": country,
        "amount": None,
        "latency_ms": None,
        "timestamp": ts_ms,
    }


def _play_attack_sequence(
    producer: base.EventProducer,
    rng: random.Random,
    stop_event: threading.Event,
) -> str | None:
    r"""Emit the auth-side attack; return the attack country on success.

    Sequence (all for user ``cust_00042``, keyed by service ``auth``):
      1. login_failure (ERROR)          \  >=2 failures trigger the pattern
      2. login_failure (ERROR)          /
      3. password_reset (INFO)
      4. login_success from NEW country (INFO)
    then the coordinator is signalled for the transaction producer.
    """
    home_country = rng.choice(NORMAL_COUNTRIES)
    attack_country = rng.choice(ATTACK_COUNTRIES)
    user = base.ATTACK_CUSTOMER_ID

    steps: list[tuple[str, str, str | None, float]] = [
        ("ERROR", f"login_failure for {user}: invalid credentials", home_country, 0.0),
        ("ERROR", f"login_failure for {user}: invalid credentials", home_country, 1.5),
        ("INFO", f"password_reset requested for {user}", home_country, 2.0),
        ("INFO", f"login_success for {user}; token issued", attack_country, 2.5),
    ]
    for level, message, country, delay in steps:
        if stop_event.is_set():
            return None
        if delay > 0:
            stop_event.wait(delay * rng.uniform(0.8, 1.6))
        record = _attack_record(level, message, base.now_ms(), country)
        producer.send_avro(TOPIC, SUBJECT, record, key=record["service"])
        base.record_event(TOPIC, "normal")

    base.ATTACK_COORDINATOR.begin_attack(attack_country)
    log.info(
        "attack sequence complete for %s from %s; coordinator signalled",
        user,
        attack_country,
    )
    return attack_country


# ---------------------------------------------------------------------------
# Producer loop
# ---------------------------------------------------------------------------
def run_log_producer(settings: Settings, stop_event: threading.Event) -> None:
    """Main loop: produce raw.logs until ``stop_event`` is set."""
    rng = random.Random()
    producer = base.make_producer(settings, client_id="log-producer")
    base.bind_topic(producer, TOPIC)

    bucket = base.make_rate_limiter(settings, "logs")

    next_attack_at = _jittered_now(ATTACK_EVERY_SEC, rng)
    next_spike_at = _jittered_now(ERROR_SPIKE_EVERY_SEC, rng)
    spike_until: float = 0.0
    spike_service: str | None = None

    log.info(
        "log producer started (topic=%s attack_every=%.0fs spike_every=%.0fs)",
        TOPIC,
        ATTACK_EVERY_SEC,
        ERROR_SPIKE_EVERY_SEC,
    )

    while not stop_event.is_set():
        now_mono = time.monotonic()

        # ---- coordinated attack ----------------------------------------
        if now_mono >= next_attack_at:
            _play_attack_sequence(producer, rng, stop_event)
            next_attack_at = _jittered_now(ATTACK_EVERY_SEC, rng)

        # ---- ERROR spike lifecycle ---------------------------------------
        if now_mono >= next_spike_at and spike_until <= now_mono:
            spike_service = rng.choice(SERVICES)
            spike_until = now_mono + rng.uniform(*ERROR_SPIKE_DURATION_SEC)
            next_spike_at = _jittered_now(ERROR_SPIKE_EVERY_SEC, rng)
            log.info("ERROR spike started on service %s", spike_service)
        if spike_until > 0 and now_mono >= spike_until:
            log.info("ERROR spike ended on service %s", spike_service)
            spike_until = 0.0
            spike_service = None

        in_spike = spike_service is not None and now_mono < spike_until

        record = _background_record(rng, base.now_ms(), forced_error=in_spike)
        if in_spike:
            record["service"] = spike_service  # type: ignore[assignment]
        producer.send_avro(TOPIC, SUBJECT, record, key=record["service"])
        base.record_event(TOPIC, "normal")

        bucket.wait(1.0, timeout=0.5)

    producer.flush(timeout=10.0)
    log.info("log producer stopped")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _jittered_now(seconds: float, rng: random.Random) -> float:
    """Monotonic timestamp of now + jittered interval."""
    return time.monotonic() + max(seconds * rng.uniform(0.8, 1.2), 1.0)
