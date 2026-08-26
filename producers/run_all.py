"""Run all PulseStream producers in one process.

Starts the sensor, transaction and log producer threads plus the Prometheus
metrics server (:9101), waits for Kafka, logs a throughput summary every 30s
and shuts down cleanly on SIGINT/SIGTERM or after ``--duration`` seconds.

Usage:
    python producers/run_all.py                 # PRODUCER_RATE from env, run forever
    python producers/run_all.py --rate 200      # override the global rate
    python producers/run_all.py --duration 300  # stop after 5 minutes
    python producers/run_all.py --no-anomalies  # disable forced anomaly bursts

Environment: see .env.example (KAFKA_BOOTSTRAP_SERVERS_HOST,
SCHEMA_REGISTRY_URL_HOST, PRODUCER_RATE, chaos ratios, ANOMALY_BURST_EVERY_SEC).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import threading
import time
from pathlib import Path

# Allow `python producers/run_all.py` from the repo root as well as -m.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from producers import base  # noqa: E402
from producers.log_producer import run_log_producer  # noqa: E402
from producers.sensor_producer import DeviceRegistry, run_sensor_producer  # noqa: E402
from producers.transaction_producer import run_transaction_producer  # noqa: E402
from shared.config import get_settings  # noqa: E402
from shared.kafka_io import wait_for_kafka  # noqa: E402

log = logging.getLogger("pulsestream.producers.run_all")

SUMMARY_INTERVAL_SEC = 30.0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=None,
        help="override PRODUCER_RATE (events/sec, split across the 3 producers)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="run for N seconds then stop (default: run until interrupted)",
    )
    parser.add_argument(
        "--no-anomalies",
        action="store_true",
        help="disable forced anomaly bursts (sets ANOMALY_BURST_EVERY_SEC=0)",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=base.METRICS_PORT,
        help=f"Prometheus metrics port (default {base.METRICS_PORT})",
    )
    return parser.parse_args(argv)


def _log_throughput_summary(
    last: dict[tuple[str, str], float], last_at: float
) -> dict[tuple[str, str], float]:
    """Log deltas since the last summary; returns the new baseline."""
    current = base.snapshot_counts()
    elapsed = max(time.monotonic() - last_at, 0.001)
    by_topic: dict[str, float] = {}
    by_kind: dict[str, float] = {}
    total_delta = 0.0
    for (topic, kind), value in current.items():
        delta = value - last.get((topic, kind), 0.0)
        if delta <= 0:
            continue
        by_topic[topic] = by_topic.get(topic, 0.0) + delta
        by_kind[kind] = by_kind.get(kind, 0.0) + delta
        total_delta += delta
    topic_str = ", ".join(f"{t}={c:.0f}" for t, c in sorted(by_topic.items()))
    kind_str = ", ".join(f"{k}={c:.0f}" for k, c in sorted(by_kind.items()))
    log.info(
        "throughput last %.0fs: %.1f ev/s total (%.0f events) | by topic: %s | by kind: %s",
        elapsed,
        total_delta / elapsed,
        total_delta,
        topic_str or "-",
        kind_str or "-",
    )
    return current


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    settings = get_settings()

    # CLI overrides take effect through the same env contract the threads read.
    if args.rate is not None:
        os.environ["PRODUCER_RATE"] = str(args.rate)
        settings = get_settings()
    if args.no_anomalies:
        os.environ["ANOMALY_BURST_EVERY_SEC"] = "0"

    stop_event = threading.Event()
    base.install_signal_handlers(stop_event)

    log.info(
        "starting producers (rate=%d ev/s, kafka=%s, registry=%s)",
        settings.producer_rate,
        settings.kafka_bootstrap,
        settings.schema_registry_ccompat,
    )

    # One shared device registry: one Postgres poll per 5 min, not per thread.
    device_registry = DeviceRegistry(settings)

    base.start_metrics_server(args.metrics_port)

    log.info("waiting for kafka at %s ...", settings.kafka_bootstrap)
    try:
        wait_for_kafka(settings.kafka_bootstrap)
    except Exception as exc:  # noqa: BLE001 - fatal: cannot produce without Kafka
        log.error("kafka not reachable: %s", exc)
        return 1
    log.info("kafka is up")

    threads = [
        threading.Thread(
            target=base.run_guarded,
            args=("sensor", run_sensor_producer, settings, stop_event),
            kwargs={"registry_loader": device_registry},
            name="producer-sensor",
            daemon=False,
        ),
        threading.Thread(
            target=base.run_guarded,
            args=("transaction", run_transaction_producer, settings, stop_event),
            name="producer-transaction",
            daemon=False,
        ),
        threading.Thread(
            target=base.run_guarded,
            args=("logs", run_log_producer, settings, stop_event),
            name="producer-logs",
            daemon=False,
        ),
    ]
    started = time.monotonic()
    for thread in threads:
        thread.start()

    last = base.snapshot_counts()
    last_at = time.monotonic()
    try:
        while not stop_event.is_set():
            stop_event.wait(SUMMARY_INTERVAL_SEC)
            last = _log_throughput_summary(last, last_at)
            last_at = time.monotonic()
            if args.duration is not None and time.monotonic() - started >= args.duration:
                log.info("duration %.0fs reached; stopping", args.duration)
                break
    finally:
        log.info("shutting down producers ...")
        stop_event.set()
        for thread in threads:
            thread.join(timeout=15.0)
            if thread.is_alive():
                log.warning("thread %s did not exit in time", thread.name)
        _log_throughput_summary(last, last_at)
        log.info("shutdown complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
