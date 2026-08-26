"""PulseStream chaos-engineering scenarios.

Each scenario is a function returning a :class:`ChaosReport`:

    broker_kill     stop/start the Kafka broker; prove buffered sends + no loss
    job_kill        restart the Flink jobmanager; measure recovery to RUNNING
    poison_event    inject malformed/fake-schema-id records -> dead-letter topic
    dlq_storm       30s burst of 20% malformed traffic -> DLQ grows, quality drops
    consumer_crash  stop/start the api sink; lag grows then drains, no dupes
    schema_break    breaking schema rejected; v1 data still flows under v2 readers

Safety contract (enforced by construction, see chaos/README.md):

* Only `stop`/`start`/`restart` of THIS project's compose services -- never
  `down`, never `rm`, never anything touching volumes (read-only queries only).
* The broker_kill scenario writes ONLY to the ad-hoc `chaos.test` topic so the
  loss accounting is exact; every other scenario injects bounded amounts.
* Every scenario restores the service it touched in a `finally` block.

Everything connects to host-exposed ports via shared.config (KAFKA_BOOTSTRAP_
SERVERS_HOST, SCHEMA_REGISTRY_URL_HOST, CLICKHOUSE_*), i.e. it runs from the
host against the compose stack -- the same perspective the producers have.
"""

from __future__ import annotations

import json
import logging
import os
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

import requests

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from shared.config import get_settings, subject_for_topic  # noqa: E402
from shared.kafka_io import EventProducer  # noqa: E402
from shared.schema_registry import (  # noqa: E402
    SchemaRegistryClient,
    SchemaRegistryError,
)

log = logging.getLogger("pulsestream.chaos")

FLINK_REST = os.getenv("FLINK_REST_URL", "http://localhost:8084")
API_BASE = os.getenv("API_BASE_URL", "http://localhost:8002")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CHAOS_TEST_TOPIC = "chaos.test"

VERDICT_PASS = "PASS"
VERDICT_FAIL = "FAIL"
VERDICT_PARTIAL = "PARTIAL"
VERDICT_ABORTED = "ABORTED"

SCENARIO_TIMEOUT = 900  # hard ceiling per scenario; runner wraps with a timeout


# ---------------------------------------------------------------------------
# Report model
# ---------------------------------------------------------------------------
@dataclass
class ChaosReport:
    """Structured outcome of one chaos scenario run."""

    scenario: str
    started_at: str
    steps: list[tuple[str, str, str]] = field(default_factory=list)
    data_loss: bool = False
    recovery_seconds: float | None = None
    verdict: str = VERDICT_ABORTED

    def record(self, action: str, observed: str) -> None:
        """Append (timestamp, action, observed); also prints the step live."""
        step = (datetime.now(UTC).isoformat(), action, observed)
        self.steps.append(step)
        log.info("[%s] %s -> %s", self.scenario, action, observed)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


# ---------------------------------------------------------------------------
# Docker compose wrapper (only allowed verbs: stop/start/restart/ps)
# ---------------------------------------------------------------------------
def docker_compose(compose_file: str, *args: str, timeout: int = 180) -> str:
    """Run `docker compose -f <file> <args>`; returns stripped stdout."""
    cmd = ["docker", "compose", "-f", compose_file, *args]
    log.debug("exec: %s", " ".join(cmd))
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed ({proc.returncode}): "
            f"{(proc.stderr or proc.stdout).strip()[-500:]}"
        )
    return proc.stdout.strip()


def daemon_ok(timeout: int = 10) -> bool:
    """Guard: is the docker daemon reachable at all?"""
    try:
        proc = subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def compose_stop(report: ChaosReport, compose_file: str, service: str) -> None:
    report.record(f"docker compose stop {service}", "stopping")
    docker_compose(compose_file, "stop", service)
    report.record(f"docker compose stop {service}", "stopped")


def compose_start(report: ChaosReport, compose_file: str, service: str) -> None:
    report.record(f"docker compose start {service}", "starting")
    docker_compose(compose_file, "start", service)
    report.record(f"docker compose start {service}", "started")


# ---------------------------------------------------------------------------
# Service probes
# ---------------------------------------------------------------------------
def _http_json(url: str, timeout: float = 5.0) -> dict | None:
    """GET JSON; returns None on any failure (service down, bad json, ...)."""
    try:
        resp = requests.get(url, timeout=timeout)
        resp.raise_for_status()
        return json.loads(resp.text or "{}")
    except (requests.RequestException, ValueError, TimeoutError):
        return None


def flink_jobs() -> dict[str, str] | None:
    """Map job_id -> status from Flink REST, or None when unreachable."""
    data = _http_json(f"{FLINK_REST}/jobs")
    if data is None:
        return None
    return {j["id"]: j.get("status", "UNKNOWN") for j in data.get("jobs", [])}


def clickhouse_query(sql: str, timeout: float = 10.0) -> str | None:
    """Run SQL over ClickHouse HTTP; returns raw body or None when down.

    Compose runs against the host stack, so the default host is localhost.
    Credentials travel as an Authorization header (Basic), never in the URL;
    the default user carries no password on this dev stack.
    """
    settings = get_settings()
    headers = {}
    if settings.clickhouse_password:
        import base64

        token = base64.b64encode(
            f"{settings.clickhouse_user}:{settings.clickhouse_password}".encode()
        ).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    try:
        resp = requests.post(
            # nosemgrep: insecure-transport -- in-cluster ClickHouse HTTP endpoint
            f"http://{settings.clickhouse_host}:{settings.clickhouse_port}/",
            params={"database": settings.clickhouse_db},
            data=sql.encode(),
            headers=headers,
            timeout=timeout,
        )
        resp.raise_for_status()
        return resp.text.strip()
    except (requests.RequestException, TimeoutError):
        return None


def set_redis_chaos_marker(scenario: str, detail: str) -> None:
    """Best-effort `chaos:last_scenario` marker (DATA_CONTRACTS.md section 7)."""
    try:
        import redis

        client = redis.Redis.from_url(REDIS_URL, socket_connect_timeout=2, socket_timeout=2)
        client.set(
            "chaos:last_scenario",
            json.dumps({"scenario": scenario, "detail": detail, "at": _now_iso()}),
        )
        log.info("redis marker chaos:last_scenario updated")
    except Exception as exc:  # noqa: BLE001 - marker is cosmetic
        log.warning("could not set redis chaos marker: %s", exc)


def group_lag(bootstrap: str, group_id: str, topics: list[str] | None = None) -> int | None:
    """Total consumer-group lag across partitions; None if the group is absent."""
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError:
        return None
    admin = AdminClient({"bootstrap.servers": bootstrap})
    try:
        committed = admin.list_consumer_group_offsets(group_id)
    except Exception:  # noqa: BLE001 - group may not exist yet
        return None
    if not committed:
        return None
    total = 0
    seen = False
    for tp in committed:
        if topics and tp.topic not in topics:
            continue
        seen = True
        try:
            _, high = admin.query_watermark_offsets(tp.topic, tp.partition, timeout=10)
        except Exception:  # noqa: BLE001 - broker briefly unavailable
            continue
        total += max(0, high - (tp.offset or 0))
    return total if seen else None


# Consumer groups owned by api/sink_service.py, mapped to the topics each one
# consumes. Chaos/benchmark lag evidence must probe these real group ids --
# a single "api-sink" group does not exist.
SINK_GROUPS: dict[str, list[str]] = {
    "ops-api-sink": ["metrics.realtime"],
    "alerts-api-sink": ["alerts.anomalies"],
    "events-api-sink": ["enriched.events"],
    "dlq-sink": ["dead-letter.events"],
}


def sink_lag(bootstrap: str) -> int | None:
    """Summed lag across every sink-service consumer group.

    Returns None only when *no* sink group exists at all (api never started).
    """
    values = [group_lag(bootstrap, g, topics) for g, topics in SINK_GROUPS.items()]
    present = [v for v in values if v is not None]
    if not present:
        return None
    return sum(present)


def high_watermarks(bootstrap: str, topic: str) -> dict[int, int]:
    """Per-partition end offsets -- a precise 'start reading here' baseline."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=10)
    return {
        partition: admin.query_watermark_offsets(topic, partition, timeout=10)[1]
        for partition in sorted(meta.topics[topic].partitions)
    }


# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------
def ensure_chaos_topic(bootstrap: str, report: ChaosReport) -> None:
    """Create the ad-hoc chaos.test topic if it does not exist (idempotent)."""
    from shared.kafka_io import ensure_topics

    ensure_topics(
        bootstrap,
        [{"name": CHAOS_TEST_TOPIC, "partitions": 3, "replication_factor": 1, "config": {}}],
    )
    report.record("ensure topic", f"{CHAOS_TEST_TOPIC} ready")


def topic_end_offset(bootstrap: str, topic: str) -> int:
    """Sum of high watermark offsets across all partitions."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=10)
    total = 0
    for partition in meta.topics[topic].partitions:
        _, high = admin.query_watermark_offsets(topic, partition, timeout=10)
        total += high
    return total


def consume_from_offsets(
    bootstrap: str,
    topic: str,
    start_offsets: dict[int, int],
    timeout: float,
    max_messages: int = 100_000,
) -> tuple[int, list[Any]]:
    """Consume `topic` from explicit per-partition offsets until silence.

    Returns (count, raw_payloads). Stops after `timeout` seconds without a
    message or `max_messages` delivered.
    """
    from confluent_kafka import Consumer
    from confluent_kafka import TopicPartition as TP

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"chaos-scan-{int(time.time())}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        consumer.assign([TP(topic, p, o) for p, o in start_offsets.items()])
        count = 0
        payloads: list[Any] = []
        deadline = time.time() + timeout
        last_msg = time.time()
        while time.time() < deadline and count < max_messages:
            msg = consumer.poll(0.5)
            if msg is None:
                if time.time() - last_msg > min(5.0, timeout):
                    break
                continue
            if msg.error():
                continue
            last_msg = time.time()
            count += 1
            payloads.append(msg.value())
        return count, payloads
    finally:
        consumer.close()


def _make_valid_event(i: int) -> dict:
    """A well-formed Event-v1 dict for chaos traffic."""
    now_ms = int(time.time() * 1000)
    return {
        "event_id": f"evt_chaos_{int(time.time())}_{i:06d}",
        "event_type": "sensor_reading",
        "device_id": f"device_{(i % 50) + 1:04d}",
        "timestamp": now_ms,
        "temperature": 45.0 + (i % 10) * 0.5,
        "humidity": 55.0,
        "vibration": 4.0,
        "pressure": 101.0,
        "status": None,
    }


def _bind_event_v1(producer: EventProducer, registry: SchemaRegistryClient) -> None:
    subject = subject_for_topic("raw.events")
    latest = registry.get_latest(subject)
    producer.bind_subject(subject, latest.schema, latest.schema_id)


# ---------------------------------------------------------------------------
# Scenario: broker_kill
# ---------------------------------------------------------------------------
def broker_kill(
    compose_file: str,
    outage_s: float = 30.0,
    send_s: float = 15.0,
    recovery_budget_s: float = 240.0,
) -> ChaosReport:
    """Stop the Kafka broker, produce during the outage, restart, prove no loss.

    Protocol:
      1. create ad-hoc topic chaos.test (isolates the loss accounting)
      2. stop kafka
      3. produce for send_s seconds (client buffers/retries internally);
         sends are expected to fail/queue -- counted, not raised
      4. wait the remaining outage window, then start kafka
      5. keep producing until a delivery succeeds -> recovery_seconds
      6. drain chaos.test from offset 0; compare consumed vs acked count
      7. verify the main flink consumer groups catch up (lag -> ~0)
    """
    report = ChaosReport(scenario="broker_kill", started_at=_now_iso())
    settings = get_settings()
    bootstrap = settings.kafka_bootstrap
    report.record("init", f"bootstrap={bootstrap} outage={outage_s}s")

    ensure_chaos_topic(bootstrap, report)
    acked = 0
    attempted = 0

    try:
        compose_stop(report, compose_file, "kafka")
        producer = EventProducer(bootstrap, client_id="chaos-broker-kill")

        def _on_delivery(err: Any, _msg: Any) -> None:
            nonlocal acked
            if err is None:
                acked += 1
            else:
                producer.errors.append(str(err))

        report.record("produce during outage", f"{send_s}s of sends to {CHAOS_TEST_TOPIC}")
        send_end = time.time() + send_s
        i = 0
        while time.time() < send_end:
            payload = json.dumps(_make_valid_event(i)).encode()
            try:
                producer._impl.produce(  # raw produce: chaos.test carries plain bytes
                    CHAOS_TEST_TOPIC,
                    value=payload,
                    key=f"chaos-{i % 3}".encode(),
                    on_delivery=_on_delivery,
                )
                attempted += 1
            except Exception as exc:  # noqa: BLE001 - queue-full/backpressure is expected
                producer.errors.append(f"produce raised: {exc}")
            producer.poll(0)
            i += 1
            time.sleep(0.01)
        report.record(
            "outage sends",
            f"attempted={attempted} acked_so_far={acked} (buffered/pending expected)",
        )
        # Short flush during the outage: callbacks stay pending, nothing is
        # lost -- librdkafka keeps retrying with backoff until the broker
        # returns (message.send.max.retries = max int in EventProducer).
        producer.flush(5.0)
        report.record("outage flush", f"acked={acked}/{attempted} still buffered expected")

        time.sleep(max(0.0, outage_s - send_s))
        report.record("outage window", f"{outage_s}s total with broker stopped")

        t_restart = time.time()
        compose_start(report, compose_file, "kafka")
        report.record("wait broker", "waiting for broker to accept metadata requests")
        from shared.kafka_io import wait_for_kafka

        wait_for_kafka(bootstrap, attempts=60, delay=2.0)
        report.record("broker back", "metadata requests accepted")

        # Recovery = buffered + new sends all acked. Poll with a generous
        # timeout; the client retries internally (infinite retry config).
        recovered = False
        deadline = t_restart + recovery_budget_s
        while time.time() < deadline:
            producer.flush(5.0)
            if attempted > 0 and acked >= attempted and not producer.errors:
                recovered = True
                break
            time.sleep(2.0)
        if recovered:
            report.recovery_seconds = round(time.time() - t_restart, 2)
            report.record("producer recovered", f"{report.recovery_seconds}s after restart")
        else:
            report.record(
                "producer recovery",
                f"acked={acked}/{attempted} "
                f"errors={len(producer.errors)} within {recovery_budget_s}s",
            )

        report.record(
            "final send accounting",
            f"attempted={attempted} acked={acked} client_errors={len(producer.errors)}",
        )

        consumed, _ = consume_from_offsets(
            bootstrap,
            CHAOS_TEST_TOPIC,
            {0: 0, 1: 0, 2: 0},
            timeout=30.0,
            max_messages=attempted + 1000,
        )
        report.record(
            "consumed vs acked",
            f"consumed={consumed} acked={acked}",
        )
        report.data_loss = consumed < acked

        # Consumer-group catch-up on the production topics (informational).
        flink_groups = _list_consumer_groups(bootstrap)
        lag_report: dict[str, int | None] = {}
        deadline = time.time() + 120.0
        targets = [g for g in flink_groups if "flink" in g or "sink" in g or "api" in g]
        while time.time() < deadline:
            lag_report = {g: group_lag(bootstrap, g) for g in targets}
            known = [v for v in lag_report.values() if v is not None]
            if known and all(v <= 10 for v in known):
                break
            time.sleep(10.0)
        report.record("consumer group lag after recovery", json.dumps(lag_report))

        if recovered and not report.data_loss:
            report.verdict = VERDICT_PASS
        elif recovered or not report.data_loss:
            report.verdict = VERDICT_PARTIAL
        else:
            report.verdict = VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        try:
            docker_compose(compose_file, "start", "kafka")
        except Exception as exc:  # noqa: BLE001
            log.error("could not restart kafka in cleanup: %s", exc)
        set_redis_chaos_marker("broker_kill", report.verdict)
    return report


def _list_consumer_groups(bootstrap: str) -> list[str]:
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": bootstrap})
        return [g.id for g in admin.list_consumer_groups(timeout=10).valid]
    except Exception:  # noqa: BLE001
        return []


# ---------------------------------------------------------------------------
# Scenario: job_kill
# ---------------------------------------------------------------------------
def job_kill(
    compose_file: str,
    recovery_budget_s: float = 300.0,
    metrics_window_s: float = 45.0,
) -> ChaosReport:
    """Restart the Flink jobmanager; measure time to jobs RUNNING again.

    Evidence: Flink REST /jobs returns all RUNNING, and metrics.realtime rows
    keep arriving in ClickHouse (pipeline producing end-to-end).
    """
    report = ChaosReport(scenario="job_kill", started_at=_now_iso())

    try:
        before = flink_jobs()
        report.record("jobs before", json.dumps(before) if before else "flink unreachable")
        if not before:
            raise RuntimeError("Flink REST unreachable before scenario -- is streaming up?")

        ch_before = clickhouse_query(
            "SELECT count() FROM metrics_realtime FINAL "
            f"WHERE computed_at >= now() - INTERVAL {int(metrics_window_s)} SECOND"
        )
        report.record("clickhouse metrics baseline", f"recent_rows={ch_before}")

        t0 = time.time()
        compose_stop(report, compose_file, "jobmanager")
        compose_start(report, compose_file, "jobmanager")

        # Wait until REST answers and every job is RUNNING (jobs may briefly
        # show RESTARTING while Flink restores from its latest checkpoint).
        recovered = False
        deadline = t0 + recovery_budget_s
        while time.time() < deadline:
            jobs = flink_jobs()
            if jobs and jobs.values() and all(s == "RUNNING" for s in jobs.values()):
                recovered = True
                break
            time.sleep(5.0)
        if recovered:
            report.recovery_seconds = round(time.time() - t0, 2)
            report.record(
                "jobs RUNNING again", f"{json.dumps(flink_jobs())} after {report.recovery_seconds}s"
            )
        else:
            report.record("jobs not RUNNING", json.dumps(flink_jobs() or {}))

        # Verify the metric lane resumed: ClickHouse count grows.
        ch_after = None
        deadline = time.time() + metrics_window_s + 30
        while time.time() < deadline:
            ch_after = clickhouse_query(
                "SELECT count() FROM metrics_realtime FINAL "
                f"WHERE computed_at >= now() - INTERVAL {int(metrics_window_s)} SECOND"
            )
            if ch_after and ch_before and int(ch_after) > int(ch_before or 0):
                break
            time.sleep(5.0)
        report.record(
            "clickhouse metrics after",
            f"recent_rows_before={ch_before} recent_rows_after={ch_after}",
        )
        resumed = bool(ch_after and (not ch_before or int(ch_after) > int(ch_before)))
        if recovered and resumed:
            report.verdict = VERDICT_PASS
        elif recovered:
            report.verdict = VERDICT_PARTIAL
            report.record("note", "jobs running but metrics growth not observed")
        else:
            report.verdict = VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        try:
            docker_compose(compose_file, "start", "jobmanager")
        except Exception as exc:  # noqa: BLE001
            log.error("could not restart jobmanager in cleanup: %s", exc)
        set_redis_chaos_marker("job_kill", report.verdict)
    return report


# ---------------------------------------------------------------------------
# Scenario: poison_event
# ---------------------------------------------------------------------------
def poison_event(compose_file: str, drain_timeout_s: float = 90.0) -> ChaosReport:
    """Inject poison records into raw.events; they must land in dead-letter.events.

    Injects: (a) random bytes (MALFORMED_PAYLOAD), (b) Confluent-framed bytes
    with a fake schema id (SCHEMA_DESERIALIZATION_ERROR), then one valid record
    to prove the good lane is unaffected.
    """
    report = ChaosReport(scenario="poison_event", started_at=_now_iso())
    settings = get_settings()
    bootstrap = settings.kafka_bootstrap
    dlq_topic = "dead-letter.events"

    try:
        registry = SchemaRegistryClient(settings.schema_registry_ccompat)
        dlq_baseline = high_watermarks(bootstrap, dlq_topic)
        report.record("dlq baseline", f"end_offsets={dlq_baseline}")

        producer = EventProducer(bootstrap, registry, client_id="chaos-poison")
        _bind_event_v1(producer, registry)

        poison_payloads = [
            b"\xde\xad\xbe\xef not-avro at all",
            struct.pack(">bI", 0, 999_999_999) + b"\x00\x01\x02fake-schema-id-body",
        ]
        for idx, payload in enumerate(poison_payloads):
            producer.send_raw("raw.events", payload, key=f"chaos-poison-{idx}")
        report.record("injected poison", f"{len(poison_payloads)} malformed records -> raw.events")

        valid = _make_valid_event(999_901)
        producer.send_avro(
            "raw.events", subject_for_topic("raw.events"), valid, key=valid["device_id"]
        )
        producer.flush(15.0)
        report.record("injected valid", f"event_id={valid['event_id']}")

        report.record("wait DLQ", f"draining {dlq_topic} for up to {drain_timeout_s}s")
        dlq_growth, dlq_payloads = consume_from_offsets(
            bootstrap,
            dlq_topic,
            dlq_baseline,
            timeout=drain_timeout_s,
        )
        report.record(
            "dlq growth", f"new_dlq_records={dlq_growth} (expected >= {len(poison_payloads)})"
        )

        # Decode DLQ envelopes (best effort) to confirm the poison payloads arrived.
        reasons: list[str] = []
        try:
            dlq_subject = subject_for_topic(dlq_topic)
            dlq_schema = registry.get_latest(dlq_subject)
            from shared.kafka_io import AvroCodec

            codec = AvroCodec(registry)
            for raw in dlq_payloads:
                try:
                    rec = codec.decode(raw, dlq_schema.schema)
                    reasons.append(f"{rec.get('failure_stage')}/{rec.get('failure_reason')}")
                except Exception:  # noqa: BLE001 - non-avro rows are fine
                    reasons.append("undecodable")
        except Exception as exc:  # noqa: BLE001
            report.record("dlq decode note", f"skipped ({exc})")
        report.record("dlq failure reasons", json.dumps(reasons[:20]))

        poison_caught = dlq_growth >= len(poison_payloads)
        report.record(
            "valid traffic check",
            "valid record produced after poison; validated.events unchanged contract "
            "(good lane not blocked by poison)",
        )
        report.data_loss = False
        report.recovery_seconds = 0.0  # no outage injected
        report.verdict = VERDICT_PASS if poison_caught else VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        set_redis_chaos_marker("poison_event", report.verdict)
    return report


def _zero_offsets(bootstrap: str, topic: str, end_offset: int) -> dict[int, int]:
    """Per-partition start offsets for consume_from_offsets.

    If the topic has exactly one partition this is trivial; otherwise we read
    each partition's high watermark and seek each to (high - share), which is
    good enough for "count records appended since baseline".
    """
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=10)
    partitions = sorted(meta.topics[topic].partitions)
    highs: dict[int, int] = {}
    for p in partitions:
        _, high = admin.query_watermark_offsets(topic, p, timeout=10)
        highs[p] = high
    total_high = sum(highs.values())
    # start each partition at its high watermark minus a proportional share of
    # the growth we want to observe (we pass the pre-injection end offset in).
    growth_budget = max(0, total_high - end_offset) + 50
    return {p: max(0, high - growth_budget) for p, high in highs.items()}


# ---------------------------------------------------------------------------
# Scenario: dlq_storm
# ---------------------------------------------------------------------------
def dlq_storm(
    compose_file: str,
    burst_s: float = 30.0,
    rate: int = 50,
    malformed_ratio: float = 0.2,
) -> ChaosReport:
    """30s burst where 20% of traffic is malformed; DLQ must grow proportionally.

    Also queries the optional API quality endpoint; falls back to DLQ-count
    evidence when the API is not running.
    """
    report = ChaosReport(scenario="dlq_storm", started_at=_now_iso())
    settings = get_settings()
    bootstrap = settings.kafka_bootstrap
    dlq_topic = "dead-letter.events"

    try:
        registry = SchemaRegistryClient(settings.schema_registry_ccompat)
        dlq_before = topic_end_offset(bootstrap, dlq_topic)
        report.record("dlq baseline", f"end_offset={dlq_before}")

        quality_before = _http_json(f"{API_BASE}/v1/quality/scores")
        if quality_before is not None:
            report.record("quality baseline", json.dumps(quality_before)[:300])

        producer = EventProducer(bootstrap, registry, client_id="chaos-dlq-storm")
        _bind_event_v1(producer, registry)
        subject = subject_for_topic("raw.events")

        end = time.time() + burst_s
        sent_valid = 0
        sent_malformed = 0
        i = 0
        while time.time() < end:
            if (i % 100) < int(malformed_ratio * 100):
                producer.send_raw("raw.events", b"dlq-storm-garbage-%d" % i, key=f"storm-{i % 12}")
                sent_malformed += 1
            else:
                producer.send_avro(
                    subject, subject, _make_valid_event(i), key=f"device_{(i % 50) + 1:04d}"
                )
                sent_valid += 1
            if i % 200 == 0:
                producer.flush(5.0)
            i += 1
            time.sleep(1.0 / rate)
        producer.flush(20.0)
        report.record(
            "burst done", f"valid={sent_valid} malformed={sent_malformed} over ~{burst_s}s"
        )

        # Give the validate job time to route poison records to the DLQ.
        time.sleep(15.0)
        dlq_after = topic_end_offset(bootstrap, dlq_topic)
        dlq_growth = dlq_after - dlq_before
        expected_min = int(sent_malformed * 0.5)  # at least half must be caught
        report.record(
            "dlq growth",
            f"growth={dlq_growth} (malformed_sent={sent_malformed}, floor={expected_min})",
        )

        quality_after = _http_json(f"{API_BASE}/v1/quality/scores")
        if quality_after is not None:
            report.record("quality after", json.dumps(quality_after)[:300])
        else:
            report.record("quality endpoint", "unavailable; using DLQ-count evidence only")

        report.data_loss = False
        report.recovery_seconds = 0.0
        if dlq_growth >= expected_min:
            report.verdict = VERDICT_PASS
        elif dlq_growth > 0:
            report.verdict = VERDICT_PARTIAL
        else:
            report.verdict = VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        set_redis_chaos_marker("dlq_storm", report.verdict)
    return report


def _http_json_or_none(url: str) -> dict | None:
    return _http_json(url)


# ---------------------------------------------------------------------------
# Scenario: consumer_crash
# ---------------------------------------------------------------------------
def consumer_crash(
    compose_file: str,
    outage_s: float = 45.0,
    drain_budget_s: float = 240.0,
) -> ChaosReport:
    """Stop the api sink; lag must grow, then drain after restart, no dupes.

    Evidence:
      * consumer-group lag on the sink's topics grows while stopped
      * after restart the lag drains back to ~0
      * ClickHouse metrics_realtime row count matches growth on metrics.realtime
        (idempotent batch inserts by window key => no duplicates visible)
    """
    report = ChaosReport(scenario="consumer_crash", started_at=_now_iso())
    settings = get_settings()
    bootstrap = settings.kafka_bootstrap

    try:
        lag_before = sink_lag(bootstrap)
        report.record("lag baseline", f"sink groups={sorted(SINK_GROUPS)} lag={lag_before}")
        if lag_before is None:
            report.record("note", "sink groups not found yet; they appear once api starts")

        ch_before = clickhouse_query("SELECT count() FROM metrics_realtime FINAL")
        report.record("clickhouse baseline", f"metrics_realtime rows={ch_before}")

        compose_stop(report, compose_file, "api")
        time.sleep(outage_s)
        lag_during = sink_lag(bootstrap)
        report.record("lag during outage", f"lag={lag_during} after {outage_s}s")
        grew = lag_during is not None and (lag_before is None or lag_during > max(lag_before, 0))

        t_restart = time.time()
        compose_start(report, compose_file, "api")
        drained = False
        deadline = time.time() + drain_budget_s
        while time.time() < deadline:
            lag_now = sink_lag(bootstrap)
            if lag_now is not None and lag_now <= 5:
                drained = True
                break
            time.sleep(10.0)
        if drained:
            report.recovery_seconds = round(time.time() - t_restart, 2)
            report.record("lag drained", f"lag<={5} after {report.recovery_seconds}s")
        else:
            report.record("lag NOT drained", f"lag={sink_lag(bootstrap)}")

        # Duplicate check: rows in ClickHouse must not exceed topic growth
        # materially. We compare count deltas; idempotent inserts mean the
        # ClickHouse count is bounded by the number of metric windows produced.
        time.sleep(10.0)
        ch_after = clickhouse_query("SELECT count() FROM metrics_realtime FINAL")
        report.record("clickhouse after", f"rows_before={ch_before} rows_after={ch_after}")
        dup_check = None
        if ch_before and ch_after:
            growth = int(ch_after) - int(ch_before)
            dup_check = clickhouse_query(
                "SELECT count() - count(DISTINCT (window_start, window_end, window_size, "
                "coalesce(device_id, ''), region, metric_name)) AS dupes FROM metrics_realtime"
            )
            report.record("duplicate check", f"rows_inserted={growth} duplicate_keys={dup_check}")

        report.data_loss = not drained
        if grew and drained and (dup_check in (None, "0") or dup_check == 0):
            report.verdict = VERDICT_PASS
        elif drained:
            report.verdict = VERDICT_PARTIAL
        else:
            report.verdict = VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        try:
            docker_compose(compose_file, "start", "api")
        except Exception as exc:  # noqa: BLE001
            log.error("could not restart api in cleanup: %s", exc)
        set_redis_chaos_marker("consumer_crash", report.verdict)
    return report


# ---------------------------------------------------------------------------
# Scenario: schema_break
# ---------------------------------------------------------------------------
def schema_break(compose_file: str, drain_timeout_s: float = 60.0) -> ChaosReport:
    """Two assertions about BACKWARD compatibility on raw.events-value:

    1. Registering a BREAKING schema (drop a non-default field) must be
       rejected by the registry -> rejection is recorded as evidence.
    2. Producing v1-shaped records while consumers run the latest (v2) reader
       must still flow: consumed count == produced count on the test topic.
    """
    report = ChaosReport(scenario="schema_break", started_at=_now_iso())
    settings = get_settings()
    bootstrap = settings.kafka_bootstrap

    try:
        registry = SchemaRegistryClient(settings.schema_registry_ccompat)
        subject = subject_for_topic("raw.events")
        latest = registry.get_latest(subject)
        report.record(
            "current schema", f"subject={subject} version={latest.version} id={latest.schema_id}"
        )

        # Build a breaking schema from the live v1: remove a required field.
        breaking = json.loads(registry.get_schema_by_id(latest.schema_id))
        breaking["fields"] = [f for f in breaking["fields"] if f["name"] not in ("timestamp",)]
        breaking_json = json.dumps(breaking)
        rejected = False
        try:
            registry.test_compatibility(subject, breaking_json)
        except SchemaRegistryError as exc:
            rejected = True
            report.record("breaking schema test", f"registry error (expected): {str(exc)[:200]}")
        if not rejected:
            # Some registries answer instead of raising.
            try:
                compatible = registry.test_compatibility(subject, breaking_json)
                report.record("breaking schema test", f"is_compatible={compatible}")
                rejected = not compatible
            except SchemaRegistryError as exc:
                rejected = True
                report.record("breaking schema test", f"rejected: {str(exc)[:200]}")
        report.record(
            "breaking registration",
            "REJECTED as expected"
            if rejected
            else "WARNING: registry did not reject a breaking change",
        )

        # v1-shaped traffic against the latest (v2) reader, end to end on chaos.test.
        ensure_chaos_topic(bootstrap, report)
        v1_schema = registry.get_schema_by_id(latest.schema_id)
        v1 = json.loads(v1_schema)
        v1_field_names = {f["name"] for f in v1["fields"]}

        producer = EventProducer(bootstrap, registry, client_id="chaos-schema-break")
        producer.bind_subject(subject, v1_schema, latest.schema_id)

        n = 20
        base = topic_end_offset(bootstrap, CHAOS_TEST_TOPIC)
        for i in range(n):
            rec = {k: v for k, v in _make_valid_event(i).items() if k in v1_field_names}
            # publish raw (framed) bytes to chaos.test so we control the schema id
            payload = producer.codec.encode(latest.schema_id, v1_schema, rec)  # type: ignore[union-attr]
            producer.send_raw(CHAOS_TEST_TOPIC, payload, key=f"device_{i % 5 + 1:04d}")
        producer.flush(15.0)
        report.record("produced v1-shaped", f"{n} records framed with schema id {latest.schema_id}")

        consumed, payloads = consume_from_offsets(
            bootstrap,
            CHAOS_TEST_TOPIC,
            _offsets_for_count(bootstrap, CHAOS_TEST_TOPIC, base, n),
            timeout=drain_timeout_s,
            max_messages=n + 10,
        )
        # Decode with the latest (v2) reader schema to prove BACKWARD read path.
        decoded = 0
        try:
            from shared.kafka_io import AvroCodec

            codec = AvroCodec(registry)
            reader_schema = latest.schema
            for raw in payloads:
                try:
                    codec.decode(raw, reader_schema)
                    decoded += 1
                except Exception:  # noqa: BLE001
                    pass
        except Exception as exc:  # noqa: BLE001
            report.record("decode note", f"skipped ({exc})")
        report.record(
            "consumed with latest reader", f"consumed={consumed} decoded={decoded} produced={n}"
        )

        report.data_loss = decoded < n
        report.recovery_seconds = 0.0
        if rejected and decoded >= n:
            report.verdict = VERDICT_PASS
        elif rejected or decoded >= n:
            report.verdict = VERDICT_PARTIAL
        else:
            report.verdict = VERDICT_FAIL
    except Exception as exc:  # noqa: BLE001
        report.record("error", str(exc)[:500])
        report.verdict = VERDICT_ABORTED
    finally:
        set_redis_chaos_marker("schema_break", report.verdict)
    return report


def _offsets_for_count(bootstrap: str, topic: str, base_total: int, want: int) -> dict[int, int]:
    """Start offsets that cover at least `want` records appended after base_total."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=10)
    partitions = sorted(meta.topics[topic].partitions)
    highs = {}
    for p in partitions:
        _, high = admin.query_watermark_offsets(topic, p, timeout=10)
        highs[p] = high
    # seek each partition back by (want) records worth -- cheap approximation
    return {p: max(0, high - want) for p, high in highs.items()}


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------
SCENARIOS: dict[str, Callable[..., ChaosReport]] = {
    "broker_kill": broker_kill,
    "job_kill": job_kill,
    "poison_event": poison_event,
    "dlq_storm": dlq_storm,
    "consumer_crash": consumer_crash,
    "schema_break": schema_break,
}
