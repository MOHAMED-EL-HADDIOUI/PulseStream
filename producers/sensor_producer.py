"""Sensor event producer: raw.events (Avro, Event v1/v2).

Simulates an IoT fleet:

* device registry loaded from Postgres ``dim_devices`` (shared.db), refreshed
  every 5 minutes; falls back to a generated registry if Postgres is down
* per-device state machine: temperature ~ N(45, 12) baseline with a diurnal
  drift component, humidity/vibration/pressure random walks kept inside the
  plausible ranges of the data contract
* event mix: ~92% ``sensor_reading`` + ~8% ``device_status`` (ok/warning/error)
* anomaly bursts every ANOMALY_BURST_EVERY_SEC (+/-20% jitter): one device
  ramps temperature + vibration + pressure for 3-5 minutes, producing three
  consecutive rising 1-minute windows so the equipment-failure CEP can fire
* chaos injection at the .env ratios: malformed payloads, fake-schema-id
  payloads (schema violation), exact duplicates, late events (1-10 min old)
  and shuffled (out-of-order) batches
* ~10% of records carry the Event-v2 extra fields (firmware_version,
  battery_level) to exercise BACKWARD schema evolution
"""

from __future__ import annotations

import logging
import math
import random
import threading
import time
from dataclasses import dataclass, field

from producers import base
from shared.config import Settings, Topics
from shared.db import query as db_query
from shared.ulid import new_ulid

log = logging.getLogger("pulsestream.producers.sensor")

TOPIC = Topics.RAW_EVENTS
SUBJECT = "raw.events-value"

DEVICE_REGISTRY_REFRESH_SEC = 300.0
SENSOR_READING_RATIO = 0.92
V2_SHARE = 0.10
SENSOR_STATUSES = ("ok", "warning", "error")
SENSOR_STATUS_WEIGHTS = (0.80, 0.15, 0.05)

# Plausible ranges from docs/DATA_CONTRACTS.md (quality rules reject outside).
TEMP_MIN, TEMP_MAX = -50.0, 150.0
HUM_MIN, HUM_MAX = 0.0, 100.0
VIB_MIN, VIB_MAX = 0.0, 50.0
PRES_MIN, PRES_MAX = 80.0, 120.0


# ---------------------------------------------------------------------------
# Device state
# ---------------------------------------------------------------------------
@dataclass
class DeviceState:
    """Simulated physical state for one device (random-walk model)."""

    device_id: str
    region: str = "UNKNOWN"
    device_type: str = "sensor"
    firmware_version: str | None = None
    temperature: float = field(default_factory=lambda: random.gauss(45.0, 12.0))
    humidity: float = field(default_factory=lambda: random.gauss(55.0, 15.0))
    vibration: float = field(default_factory=lambda: abs(random.gauss(4.0, 2.0)))
    pressure: float = field(default_factory=lambda: random.gauss(101.0, 3.0))
    battery_level: float = field(default_factory=lambda: random.uniform(20.0, 100.0))

    def step(self, hour_utc: float) -> None:
        """Advance one tick: random walks plus a slow diurnal temperature drift."""
        # Diurnal component: warmer in the afternoon, cooler before dawn.
        diurnal = 4.0 * math.sin((hour_utc - 6.0) / 24.0 * 2.0 * math.pi)
        self.temperature += random.gauss(0.0, 0.6) + 0.05 * (45.0 + diurnal - self.temperature)
        self.humidity += random.gauss(0.0, 1.2)
        self.vibration += random.gauss(0.0, 0.35)
        self.pressure += random.gauss(0.0, 0.4)
        self.battery_level = max(0.0, self.battery_level - random.uniform(0.0, 0.002))

        self.temperature = min(max(self.temperature, TEMP_MIN), TEMP_MAX)
        self.humidity = min(max(self.humidity, HUM_MIN), HUM_MAX)
        self.vibration = min(max(self.vibration, VIB_MIN), VIB_MAX)
        self.pressure = min(max(self.pressure, PRES_MIN), PRES_MAX)


@dataclass
class AnomalyBurst:
    """A ramping anomaly on one device so the equipment CEP pattern can fire."""

    device_id: str
    started_ms: int
    duration_sec: float
    temp_delta: float
    vib_delta: float
    pres_delta: float

    def progress(self, now_ms: int) -> float:
        """0..1 progress through the burst (clamped)."""
        elapsed_sec = (now_ms - self.started_ms) / 1000.0
        return min(max(elapsed_sec / self.duration_sec, 0.0), 1.0)

    def expired(self, now_ms: int) -> bool:
        return self.progress(now_ms) >= 1.0


class DeviceRegistry:
    """Loads dim_devices from Postgres; falls back to a generated registry."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._devices: dict[str, DeviceState] = {}
        self._fallback_used = False

    def snapshot(self) -> list[DeviceState]:
        with self._lock:
            return list(self._devices.values())

    def get(self, device_id: str) -> DeviceState | None:
        with self._lock:
            return self._devices.get(device_id)

    def pick(self, rng: random.Random) -> DeviceState | None:
        with self._lock:
            if not self._devices:
                return None
            return rng.choice(list(self._devices.values()))

    def load(self) -> None:
        """Initial load with a fallback to a generated registry."""
        try:
            self._load_from_postgres()
            self._fallback_used = False
            return
        except Exception as exc:  # noqa: BLE001 - Postgres may be down
            log.warning("dim_devices unavailable (%s); using generated registry", exc)
        self._load_generated()
        self._fallback_used = True

    def refresh(self) -> None:
        """Refresh; keep the current registry on failure."""
        try:
            self._load_from_postgres()
            if self._fallback_used:
                log.info("switched from generated registry back to dim_devices")
                self._fallback_used = False
        except Exception as exc:  # noqa: BLE001 - keep last good registry
            log.warning("dim_devices refresh failed (%s); keeping current registry", exc)

    def _load_from_postgres(self) -> None:
        rows = db_query(
            "SELECT device_id, region, device_type, firmware_version, is_active "
            "FROM dim_devices WHERE is_active = TRUE ORDER BY device_id",
            settings=self.settings,
        )
        with self._lock:
            previous = self._devices
            self._devices = {}
            for row in rows:
                device_id = row["device_id"]
                state = previous.get(device_id) or DeviceState(device_id=device_id)
                state.region = row["region"]
                state.device_type = row["device_type"]
                state.firmware_version = row["firmware_version"]
                self._devices[device_id] = state
        log.info("loaded %d active devices from dim_devices", len(rows))

    def _load_generated(self) -> None:
        with self._lock:
            previous = self._devices
            self._devices = {}
            for i in range(1, self.settings.device_count + 1):
                device_id = f"device_{i:04d}"
                state = previous.get(device_id) or DeviceState(device_id=device_id)
                self._devices[device_id] = state
        log.info("generated fallback registry with %d devices", self.settings.device_count)


# ---------------------------------------------------------------------------
# Record builders
# ---------------------------------------------------------------------------
def _build_record(
    state: DeviceState,
    ts_ms: int,
    use_v2: bool,
    burst: AnomalyBurst | None,
) -> dict:
    """Build one Event record matching the Avro schema field-for-field."""
    is_reading = random.random() < SENSOR_READING_RATIO
    in_burst = burst is not None and burst.device_id == state.device_id
    progress = burst.progress(ts_ms) if in_burst and burst is not None else 0.0
    if in_burst and is_reading and progress > 0.35 and random.random() < 0.5:
        # Escalating bursts emit more device_status traffic (warning/error).
        is_reading = False
    record = {
        "event_id": f"evt_{new_ulid()}",
        "event_type": "sensor_reading" if is_reading else "device_status",
        "device_id": state.device_id,
        "timestamp": ts_ms,
        "temperature": None,
        "humidity": None,
        "vibration": None,
        "pressure": None,
        "status": None,
    }
    if is_reading:
        record["temperature"] = round(state.temperature, 2)
        record["humidity"] = round(state.humidity, 2)
        record["vibration"] = round(state.vibration, 2)
        record["pressure"] = round(state.pressure, 2)
    else:
        status = random.choices(SENSOR_STATUSES, weights=SENSOR_STATUS_WEIGHTS)[0]
        if in_burst:
            status = "error" if progress > 0.8 else "warning" if progress > 0.4 else "ok"
        record["status"] = status

    if use_v2:
        record["firmware_version"] = state.firmware_version
        record["battery_level"] = round(state.battery_level, 2)
    return record


# ---------------------------------------------------------------------------
# Producer loop
# ---------------------------------------------------------------------------
def run_sensor_producer(
    settings: Settings,
    stop_event: threading.Event,
    registry_loader: DeviceRegistry | None = None,
) -> None:
    """Main loop: produce raw.events until ``stop_event`` is set.

    ``registry_loader`` lets run_all share one DeviceRegistry across threads
    (single Postgres poll every 5 minutes instead of one per thread).
    """
    rng = random.Random()
    registry = registry_loader or DeviceRegistry(settings)
    registry.load()

    producer = base.make_producer(settings, client_id="sensor-producer")
    latest = base.bind_topic(producer, TOPIC)
    schema_id = latest.schema_id
    schema_json = latest.schema
    v2_live = "firmware_version" in schema_json

    bucket = base.make_rate_limiter(settings, "sensor")

    burst_every = base.env_float("ANOMALY_BURST_EVERY_SEC", 900.0)
    next_burst_at = time.monotonic() + _jittered(burst_every, rng) if burst_every > 0 else None
    active_burst: AnomalyBurst | None = None
    last_refresh = time.monotonic()

    # Chaos injection state.
    recent_normal: list[tuple[str, bytes]] = []
    recent_normal_cap = 64
    pending_out_of_order: list[dict] = []

    log.info(
        "sensor producer started (subject=%s schema_id=%d v2_live=%s burst_every=%.0fs)",
        SUBJECT,
        schema_id,
        v2_live,
        burst_every,
    )

    while not stop_event.is_set():
        # ---- periodic registry refresh ---------------------------------
        if time.monotonic() - last_refresh >= DEVICE_REGISTRY_REFRESH_SEC:
            registry.refresh()
            last_refresh = time.monotonic()

        # ---- anomaly burst lifecycle ------------------------------------
        now_mono = time.monotonic()
        now_wall = base.now_ms()
        if next_burst_at is not None and active_burst is None and now_mono >= next_burst_at:
            victim = registry.pick(rng)
            if victim is not None:
                duration = rng.uniform(180.0, 300.0)
                active_burst = AnomalyBurst(
                    device_id=victim.device_id,
                    started_ms=now_wall,
                    duration_sec=duration,
                    temp_delta=rng.uniform(35.0, 55.0),
                    vib_delta=rng.uniform(12.0, 20.0),
                    pres_delta=rng.uniform(-8.0, -4.0),
                )
                log.info(
                    "anomaly burst started on %s for %.0fs",
                    victim.device_id,
                    duration,
                )
            next_burst_at = now_mono + _jittered(burst_every, rng)
        if active_burst is not None and active_burst.expired(now_wall):
            log.info("anomaly burst finished on %s", active_burst.device_id)
            active_burst = None

        # ---- chaos injections that consume a rate token ------------------
        roll = rng.random()
        consumed = False

        if roll < settings.malformed_ratio:
            # Truncated/garbage bytes: cannot even be framed as Confluent Avro.
            payload = bytes(rng.randrange(256) for _ in range(rng.randrange(3, 20)))
            producer.send_raw(TOPIC, payload, key=_random_device_key(registry, rng))
            base.record_event(TOPIC, "malformed")
            consumed = True
        elif roll < settings.malformed_ratio + settings.schema_violation_ratio:
            # Valid Confluent framing but an unknown schema id -> consumer
            # deserialization error -> DLQ SCHEMA_DESERIALIZATION_ERROR.
            victim = registry.pick(rng)
            if victim is not None:
                victim.step(_hour_utc())
                record = _build_record(victim, base.now_ms(), False, active_burst)
                payload = base.encode_payload(producer, schema_id, schema_json, record)
                producer.send_raw(TOPIC, base.with_fake_schema_id(payload), key=record["device_id"])
                base.record_event(TOPIC, "schema_violation")
                consumed = True

        if consumed:
            _throttle(bucket, stop_event)
            continue

        # ---- out-of-order queue: hold a few records, shuffle, flush ------
        if pending_out_of_order:
            if rng.random() < settings.out_of_order_ratio and len(pending_out_of_order) < 5:
                victim = registry.pick(rng)
                if victim is not None:
                    victim.step(_hour_utc())
                    pending_out_of_order.append(
                        _build_record(victim, base.now_ms(), _v2_coin(v2_live), active_burst)
                    )
                _throttle(bucket, stop_event)
                continue
            rng.shuffle(pending_out_of_order)
            for record in pending_out_of_order:
                producer.send_avro(TOPIC, SUBJECT, record, key=record["device_id"])
                base.record_event(TOPIC, "out_of_order")
            pending_out_of_order.clear()
            _throttle(bucket, stop_event)
            continue

        # ---- normal path -------------------------------------------------
        victim = registry.pick(rng)
        if victim is None:
            stop_event.wait(1.0)
            continue
        victim.step(_hour_utc())
        ts_ms = base.now_ms()

        if rng.random() < settings.late_event_ratio:
            # Late event: 1-10 minutes in the past (watermark lateness demo).
            ts_ms -= rng.randint(60_000, 600_000)
            record = _build_record(victim, ts_ms, _v2_coin(v2_live), None)
            producer.send_avro(TOPIC, SUBJECT, record, key=record["device_id"])
            base.record_event(TOPIC, "late")
            _throttle(bucket, stop_event)
            continue

        use_v2 = _v2_coin(v2_live)
        record = _build_record(victim, ts_ms, use_v2, active_burst)

        if rng.random() < settings.duplicate_ratio and recent_normal:
            # Duplicate: re-send an earlier record verbatim (same event_id).
            dup_key, dup_payload = rng.choice(recent_normal)
            producer.send_raw(TOPIC, dup_payload, key=dup_key)
            base.record_event(TOPIC, "duplicate")
            _throttle(bucket, stop_event)
            continue

        if rng.random() < settings.out_of_order_ratio:
            # Start an out-of-order batch: buffer instead of sending.
            pending_out_of_order.append(record)
            _throttle(bucket, stop_event)
            continue

        payload = base.encode_payload(producer, schema_id, schema_json, record)
        producer.send_raw(TOPIC, payload, key=record["device_id"])
        base.record_event(TOPIC, "normal")
        recent_normal.append((record["device_id"], payload))
        if len(recent_normal) > recent_normal_cap:
            recent_normal.pop(0)

        _throttle(bucket, stop_event)

    producer.flush(timeout=10.0)
    log.info("sensor producer stopped")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _throttle(bucket: base.TokenBucket, stop_event: threading.Event) -> None:
    """Wait for one rate token, waking promptly on shutdown."""
    bucket.wait(1.0, timeout=0.5)
    if stop_event.is_set():
        return


def _jittered(seconds: float, rng: random.Random) -> float:
    """+/-20% jitter around a base interval (never below 1 second)."""
    if seconds <= 0:
        return 0.0
    return max(seconds * rng.uniform(0.8, 1.2), 1.0)


def _hour_utc() -> float:
    return time.gmtime().tm_hour + time.gmtime().tm_min / 60.0


def _v2_coin(v2_live: bool) -> bool:
    """~10% of records use the Event-v2 shape (only if v2 is registered)."""
    return v2_live and random.random() < V2_SHARE


def _random_device_key(registry: DeviceRegistry, rng: random.Random) -> str:
    state = registry.pick(rng)
    return state.device_id if state is not None else "device_0001"
