"""Transaction producer: raw.transactions (Avro) + raw.transactions.spark (JSON).

Simulates an e-commerce payment stream:

* Poisson-ish inter-arrival times (exponential gaps)
* lognormal order amounts (mean/shape from the historical sample generator)
* status mix: ~88% completed, ~5% failed, ~7% created
* payment method + country mix from the data contract
* every record is mirrored as plain JSON to ``raw.transactions.spark`` so the
  Spark Structured Streaming comparison lane sees identical data
* participates in the coordinated security attack: shortly after the log
  producer plays the auth sequence for ``cust_00042``, this producer emits
  one large (> $5000) transaction in the attack country to complete the CEP
  pattern. Coordination is via the shared ``base.ATTACK_COORDINATOR``.
"""

from __future__ import annotations

import logging
import random
import threading
import time

from producers import base
from shared.config import Settings, Topics
from shared.ulid import new_ulid

log = logging.getLogger("pulsestream.producers.transaction")

TOPIC = Topics.RAW_TRANSACTIONS
SPARK_TOPIC = Topics.RAW_TRANSACTIONS_SPARK
SUBJECT = f"{TOPIC}-value"

# Status mix from docs/DATA_CONTRACTS.md (completed / failed / created).
STATUSES = ("completed", "failed", "created")
STATUS_WEIGHTS = (0.88, 0.05, 0.07)

PAYMENT_METHODS = ("card", "wallet", "bank_transfer", "cash_on_delivery")
PAYMENT_WEIGHTS = (0.45, 0.30, 0.15, 0.10)

COUNTRIES = ("MA", "FR", "ES", "DE", "US", "AE", "BR", "IN")
COUNTRY_WEIGHTS = (0.22, 0.14, 0.12, 0.12, 0.16, 0.10, 0.07, 0.07)

CURRENCIES = ("USD", "EUR", "MAD", "AED")
CURRENCY_WEIGHTS = (0.55, 0.25, 0.12, 0.08)

CUSTOMER_POOL_SIZE = 5000

# Coordinated attack tuning.
ATTACK_EMIT_DELAY_SEC = (3.0, 12.0)  # large txn lands shortly after auth events
ATTACK_MIN_AMOUNT = 5000.0


# ---------------------------------------------------------------------------
# Record builder
# ---------------------------------------------------------------------------
def _build_record(rng: random.Random, ts_ms: int) -> dict:
    """Build one Transaction record matching the Avro schema exactly."""
    return {
        "transaction_id": f"txn_{new_ulid()}",
        "customer_id": f"cust_{rng.randint(1, CUSTOMER_POOL_SIZE):05d}",
        "amount": round(rng.lognormvariate(3.5, 1.1), 2),
        "currency": rng.choices(CURRENCIES, weights=CURRENCY_WEIGHTS)[0],
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
        "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0],
        "country": rng.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0],
        "timestamp": ts_ms,
    }


def _build_attack_record(rng: random.Random, ts_ms: int, country: str) -> dict:
    """Large transaction for the attack victim, in the attack country."""
    return {
        "transaction_id": f"txn_{new_ulid()}",
        "customer_id": base.ATTACK_CUSTOMER_ID,
        "amount": round(ATTACK_MIN_AMOUNT + rng.lognormvariate(7.5, 0.4), 2),
        "currency": "USD",
        "status": "completed",
        "payment_method": "card",
        "country": country,
        "timestamp": ts_ms,
    }


# ---------------------------------------------------------------------------
# Producer loop
# ---------------------------------------------------------------------------
def run_transaction_producer(settings: Settings, stop_event: threading.Event) -> None:
    """Main loop: produce transactions + JSON mirror until ``stop_event``."""
    rng = random.Random()
    producer = base.make_producer(settings, client_id="transaction-producer")
    base.bind_topic(producer, TOPIC)

    bucket = base.make_rate_limiter(settings, "transaction")

    # Pending attack emission: (ready_at_monotonic, country). None when idle.
    pending_attack: tuple[float, str] | None = None

    log.info(
        "transaction producer started (topic=%s mirror=%s attack customer=%s)",
        TOPIC,
        SPARK_TOPIC,
        base.ATTACK_CUSTOMER_ID,
    )

    while not stop_event.is_set():
        now_mono = time.monotonic()

        # ---- coordinated attack: arm / emit ------------------------------
        # The log producer leads the attack (~every 10 min); poll the
        # coordinator every iteration and emit the large transaction shortly
        # after the auth sequence completes.
        if pending_attack is None:
            attack = base.ATTACK_COORDINATOR.consume_attack()
            if attack is not None:
                _window_start_ms, attack_country = attack
                delay = rng.uniform(*ATTACK_EMIT_DELAY_SEC)
                pending_attack = (now_mono + delay, attack_country)
                log.info(
                    "attack window consumed; large txn for %s in %.1fs (country=%s)",
                    base.ATTACK_CUSTOMER_ID,
                    delay,
                    attack_country,
                )

        if pending_attack is not None and now_mono >= pending_attack[0]:
            attack_country = pending_attack[1]
            record = _build_attack_record(rng, base.now_ms(), attack_country)
            _emit(producer, record)
            log.info("attack transaction emitted for %s", base.ATTACK_CUSTOMER_ID)
            pending_attack = None

        # ---- normal production ------------------------------------------
        record = _build_record(rng, base.now_ms())
        _emit(producer, record)

        # Poisson-ish pacing: exponential inter-arrival around the rate slice.
        _throttle_poisson(bucket, rng, stop_event)

    producer.flush(timeout=10.0)
    log.info("transaction producer stopped")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _emit(producer: base.EventProducer, record: dict) -> None:
    """Send one transaction as Avro and mirror it as JSON for the Spark lane."""
    key = record["customer_id"]
    producer.send_avro(TOPIC, SUBJECT, record, key=key)
    producer.send_json(SPARK_TOPIC, record, key=key)
    base.record_event(TOPIC, "normal")


def _throttle_poisson(
    bucket: base.TokenBucket, rng: random.Random, stop_event: threading.Event
) -> None:
    """Rate-limit with Poisson-ish (exponential) inter-arrival jitter."""
    bucket.wait(1.0, timeout=0.5)
    if stop_event.is_set():
        return
    # Exponential gap with mean ~= 1/rate, clamped so we never spin too long.
    if bucket.rate > 0:
        gap = min(rng.expovariate(bucket.rate), 1.0)
        if gap > 0:
            stop_event.wait(gap)


def _jittered(seconds: float, rng: random.Random) -> float:
    if seconds <= 0:
        return 0.0
    return max(seconds * rng.uniform(0.8, 1.2), 1.0)
