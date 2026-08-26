"""PulseStream throughput/latency benchmark — the repo's engineering evidence.

Sustains a target event rate against ``raw.events`` for a fixed duration and
measures what the platform actually delivers (docs: Project.txt "make it
measurable", docs/DATA_CONTRACTS.md §2):

* achieved ingestion throughput (acked events/sec, delivery errors)
* end-to-end validation latency: events sampled on ``validated.events``,
  latency = consume time − event timestamp (requires the Flink lane)
* window latency: ``metrics.realtime`` rows, ``computed_at − window_end``
* DLQ growth during the run and Flink consumer-group lag snapshots

Degrades gracefully when the streaming lane is not running: latency/lag
fields are reported as null with a note instead of failing the run.

Usage (Makefile wraps this):

    python benchmarks/run_benchmark.py --rate 1000 --duration 60
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from producers import base  # noqa: E402
from shared.config import Topics, get_settings  # noqa: E402
from shared.kafka_io import wait_for_kafka  # noqa: E402

log = logging.getLogger("pulsestream.benchmark")

SILENCE_TIMEOUT_S = 20.0  # stop scanning a lane after this much quiet


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=settings.producer_rate,
        help="target events/sec (default: PRODUCER_RATE)",
    )
    parser.add_argument(
        "--duration", type=float, default=60.0, help="produce for N seconds (default 60)"
    )
    parser.add_argument(
        "--devices",
        type=int,
        default=settings.device_count,
        help="distinct device ids (default: DEVICE_COUNT)",
    )
    parser.add_argument(
        "--report-out",
        default=str(REPO_ROOT / "benchmarks" / "reports" / "latest.json"),
        help="where to write the JSON report",
    )
    parser.add_argument(
        "--skip-latency",
        action="store_true",
        help="skip the validated/metrics lane scans (produce-only)",
    )
    return parser.parse_args(argv)


def make_event(i: int, devices: int) -> dict:
    """A realistic Event-v2 shaped record (nullable v2 fields are v1-safe)."""
    device_id = f"device_{random.randrange(1, devices + 1):04d}"
    now_ms = int(time.time() * 1000)
    return {
        "event_id": f"evt_bench_{int(time.time())}_{i:08d}",
        "event_type": "sensor_reading",
        "device_id": device_id,
        "timestamp": now_ms,
        "temperature": round(random.gauss(45.0, 8.0), 2),
        "humidity": round(min(100.0, max(0.0, random.gauss(55.0, 10.0))), 2),
        "vibration": round(abs(random.gauss(4.0, 1.5)), 2),
        "pressure": round(random.gauss(101.0, 2.0), 2),
        "status": None,
        "firmware_version": f"4.{random.randrange(1, 9)}.{random.randrange(0, 10)}",
        "battery_level": round(random.uniform(20.0, 100.0), 1),
    }


def _watermarks(topic: str) -> dict[int, int]:
    """End offsets for every partition of ``topic`` (baseline for scanning)."""
    from confluent_kafka.admin import AdminClient

    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    meta = admin.list_topics(timeout=10)
    return {
        p: admin.query_watermark_offsets(topic, p, timeout=10)[1]
        for p in sorted(meta.topics[topic].partitions)
    }


def _group_lag_snapshot(groups: list[str]) -> dict[str, int] | None:
    """Total lag per consumer group; None when confluent_kafka/admin fails."""
    try:
        from confluent_kafka.admin import AdminClient

        settings = get_settings()
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        snapshot: dict[str, int] = {}
        for group in groups:
            try:
                committed = admin.list_consumer_group_offsets(group)
            except Exception:  # noqa: BLE001 - group may not exist
                continue
            total = 0
            for tp in committed or []:
                try:
                    _, high = admin.query_watermark_offsets(tp.topic, tp.partition, timeout=10)
                except Exception:  # noqa: BLE001
                    continue
                total += max(0, high - (tp.offset or 0))
            snapshot[group] = total
        return snapshot or None
    except Exception:  # noqa: BLE001
        return None


def produce_phase(args: argparse.Namespace) -> dict:
    """Produce at the target rate; returns send-side measurements."""
    settings = get_settings()
    producer = base.make_producer(settings, client_id="pulsestream-benchmark")
    schema = base.bind_topic(producer, Topics.RAW_EVENTS)

    bucket = base.TokenBucket(rate_per_sec=args.rate, burst=max(64, args.rate))
    acked = 0
    sent = 0
    latencies_start: dict[str, int] = {}  # event_id -> produce epoch ms (sampled)

    def _on_delivery(err: object, msg: object) -> None:
        nonlocal acked
        if err is None:
            acked += 1
        else:
            producer.errors.append(str(err))

    log.info("producing %.0fs at %d ev/s across %d devices", args.duration, args.rate, args.devices)
    t_end = time.monotonic() + args.duration
    i = 0
    last_report = time.monotonic()
    while time.monotonic() < t_end:
        bucket.wait(1.0, timeout=5.0)
        event = make_event(i, args.devices)
        payload = base.encode_payload(producer, schema.schema_id, schema.schema, event)
        if producer._backend == "confluent-kafka":
            # raw produce so our own ack counter (not the producer's) is measured
            producer._impl.produce(
                Topics.RAW_EVENTS,
                value=payload,
                key=event["device_id"].encode(),
                on_delivery=_on_delivery,
            )
        else:  # kafka-python fallback: send is async, acks counted as sent
            producer._impl.send(Topics.RAW_EVENTS, value=payload, key=event["device_id"].encode())
            acked += 1
        if i % 10 == 0:  # sample 10% of event_ids for the latency scan
            latencies_start[event["event_id"]] = event["timestamp"]
        sent += 1
        i += 1
        producer.poll(0)
        now = time.monotonic()
        if now - last_report >= 10.0:
            elapsed = args.duration - max(0.0, t_end - now)
            log.info(
                "  %.0fs in: sent=%d acked=%d (%.0f ev/s)",
                elapsed,
                sent,
                acked,
                acked / max(elapsed, 0.001),
            )
            last_report = now
    producer.flush(30.0)
    log.info("produce phase done: sent=%d acked=%d errors=%d", sent, acked, len(producer.errors))
    return {
        "events_sent": sent,
        "events_acked": acked,
        "delivery_errors": producer.errors[:20],
        "delivery_error_count": len(producer.errors),
        "achieved_throughput_eps": round(acked / max(args.duration, 0.001), 1),
        "sampled_event_ids": latencies_start,
    }


def scan_validated_latency(samples: dict[str, int]) -> dict | None:
    """Consume validated.events appended during the run; match sampled ids."""
    from confluent_kafka import Consumer
    from confluent_kafka import TopicPartition as TP

    settings = get_settings()
    try:
        baseline = _watermarks(Topics.VALIDATED_EVENTS)
    except Exception as exc:  # noqa: BLE001
        log.warning("cannot watermark validated.events: %s", exc)
        return None

    from shared.kafka_io import AvroCodec
    from shared.schema_registry import SchemaRegistryClient

    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    codec = AvroCodec(registry)
    reader = registry.get_latest(f"{Topics.VALIDATED_EVENTS}-value").schema

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": f"benchmark-scan-{int(time.time())}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    latencies: list[float] = []
    seen = 0
    try:
        consumer.assign([TP(Topics.VALIDATED_EVENTS, p, o) for p, o in baseline.items()])
        deadline = time.time() + SILENCE_TIMEOUT_S * 3
        last_msg = time.time()
        while time.time() < deadline and len(latencies) < len(samples):
            msg = consumer.poll(0.5)
            if msg is None:
                if time.time() - last_msg > SILENCE_TIMEOUT_S:
                    break
                continue
            if msg.error():
                continue
            last_msg = time.time()
            seen += 1
            try:
                rec = codec.decode(msg.value(), reader)
            except Exception:  # noqa: BLE001 - a non-decodable row is possible
                continue
            event_id = rec.get("event_id")
            if event_id in samples:
                latency = time.time() * 1000 - samples[event_id]
                if latency > 0:
                    latencies.append(latency)
    finally:
        consumer.close()

    if not latencies:
        return {
            "scanned": seen,
            "matched": 0,
            "note": "no sampled events observed on validated.events "
            "(Flink validate job not running?)",
        }
    latencies.sort()
    return {
        "scanned": seen,
        "matched": len(latencies),
        "avg_ms": round(statistics.fmean(latencies), 1),
        "p50_ms": round(latencies[len(latencies) // 2], 1),
        "p95_ms": round(latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))], 1),
    }


def scan_window_latency() -> dict | None:
    """metrics.realtime rows appended during the run: computed_at − window_end."""
    from confluent_kafka import Consumer
    from confluent_kafka import TopicPartition as TP

    settings = get_settings()
    try:
        baseline = _watermarks(Topics.METRICS_REALTIME)
    except Exception as exc:  # noqa: BLE001
        log.warning("cannot watermark metrics.realtime: %s", exc)
        return None

    from shared.kafka_io import AvroCodec
    from shared.schema_registry import SchemaRegistryClient

    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    codec = AvroCodec(registry)
    reader = registry.get_latest(f"{Topics.METRICS_REALTIME}-value").schema

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": f"benchmark-window-{int(time.time())}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    latencies: list[float] = []
    seen = 0
    try:
        consumer.assign([TP(Topics.METRICS_REALTIME, p, o) for p, o in baseline.items()])
        deadline = time.time() + SILENCE_TIMEOUT_S * 2
        last_msg = time.time()
        while time.time() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                if time.time() - last_msg > SILENCE_TIMEOUT_S:
                    break
                continue
            if msg.error():
                continue
            last_msg = time.time()
            seen += 1
            try:
                rec = codec.decode(msg.value(), reader)
            except Exception:  # noqa: BLE001
                continue
            window_end = rec.get("window_end")
            computed_at = rec.get("computed_at")
            if window_end and computed_at and computed_at >= window_end:
                latencies.append(float(computed_at - window_end))
    finally:
        consumer.close()

    if not latencies:
        return {
            "scanned": seen,
            "note": "no window metrics observed (Flink aggregation job not running?)",
        }
    latencies.sort()
    return {
        "scanned": seen,
        "avg_after_window_close_ms": round(statistics.fmean(latencies), 1),
        "p95_after_window_close_ms": round(
            latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))], 1
        ),
    }


def dlq_growth(before: dict[int, int]) -> int | None:
    try:
        after = _watermarks(Topics.DEAD_LETTER)
        return max(0, sum(after.values()) - sum(before.values()))
    except Exception as exc:  # noqa: BLE001
        log.warning("cannot measure DLQ growth: %s", exc)
        return None


def append_readme_row(report: dict) -> None:
    """Keep a human-readable run log next to the JSON reports."""
    path = REPO_ROOT / "benchmarks" / "README.md"
    header = (
        "# Benchmarks\n\nEngineering evidence for the PulseStream platform "
        "(see `run_benchmark.py`; JSON reports land in `benchmarks/reports/`).\n\n"
        "## Run log\n\n"
        "| When (UTC) | Target ev/s | Duration | Acked | Achieved ev/s | "
        "Validate lat avg/p95 ms | DLQ growth |\n"
        "|---|---|---|---|---|---|---|\n"
    )
    vl = report.get("validation_latency") or {}
    lat = (
        f"{vl.get('avg_ms', '-')}/{vl.get('p95_ms', '-')}" if vl.get("avg_ms") is not None else "-"
    )
    row = (
        f"| {report['started_at'][:19]} | {report['target_rate_eps']} | "
        f"{report['duration_s']}s | {report['events_acked']} | "
        f"{report['achieved_throughput_eps']} | {lat} | {report.get('dlq_growth', '-')} |\n"
    )
    if path.exists():
        with path.open("a", encoding="utf-8") as fh:
            fh.write(row)
    else:
        path.write_text(header + row, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    settings = get_settings()

    log.info(
        "benchmark: rate=%d ev/s duration=%.0fs devices=%d kafka=%s",
        args.rate,
        args.duration,
        args.devices,
        settings.kafka_bootstrap,
    )
    try:
        wait_for_kafka(settings.kafka_bootstrap, attempts=10, delay=2.0)
    except Exception as exc:  # noqa: BLE001
        log.error("kafka not reachable (%s) — start the core profile first: make up-core", exc)
        return 2

    dlq_before: dict[int, int] = {}
    try:
        dlq_before = _watermarks(Topics.DEAD_LETTER)
    except Exception:  # noqa: BLE001
        pass
    lag_before = _group_lag_snapshot(
        [
            "flink-validate",
            "flink-aggregate",
            "ops-api-sink",
            "alerts-api-sink",
            "events-api-sink",
            "dlq-sink",
        ]
    )

    started_at = datetime.now(UTC).isoformat()
    produce = produce_phase(args)

    validation_latency = None
    window_latency = None
    if not args.skip_latency:
        log.info("scanning validated/events + metrics lanes for latency evidence ...")
        validation_latency = scan_validated_latency(produce.pop("sampled_event_ids"))
        window_latency = scan_window_latency()
    else:
        produce.pop("sampled_event_ids", None)

    report = {
        "started_at": started_at,
        "target_rate_eps": args.rate,
        "duration_s": args.duration,
        "devices": args.devices,
        **produce,
        "validation_latency": validation_latency,
        "window_latency": window_latency,
        "dlq_growth": dlq_growth(dlq_before),
        "kafka_lag_before": lag_before,
        "kafka_lag_after": _group_lag_snapshot(
            [
                "flink-validate",
                "flink-aggregate",
                "ops-api-sink",
                "alerts-api-sink",
                "events-api-sink",
                "dlq-sink",
            ]
        ),
    }

    out = Path(args.report_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    append_readme_row(report)

    print("\n=== benchmark summary ===")
    print(f"  target rate       : {args.rate} ev/s")
    print(f"  duration          : {args.duration:.0f}s")
    print(
        f"  sent / acked      : {report['events_sent']} / {report['events_acked']} "
        f"(errors: {report['delivery_error_count']})"
    )
    print(f"  achieved          : {report['achieved_throughput_eps']} ev/s")
    if validation_latency and validation_latency.get("avg_ms") is not None:
        print(
            f"  validate latency  : avg {validation_latency['avg_ms']} ms, "
            f"p95 {validation_latency['p95_ms']} ms ({validation_latency['matched']} matched)"
        )
    else:
        print("  validate latency  : n/a (streaming lane not observed)")
    if window_latency and "avg_after_window_close_ms" in window_latency:
        print(
            f"  window latency    : avg {window_latency['avg_after_window_close_ms']} ms "
            f"after window close"
        )
    print(f"  dlq growth        : {report['dlq_growth']}")
    print(f"  report            : {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
