"""Batch CSV loader: historical backfill path (REST/CSV ingestion source).

Reads CSV/JSON-lines files from a directory, minimally validates rows, and
publishes them to the matching raw topic (Avro-framed via the Schema Registry).
Demonstrates the batch -> stream bridge and gives benchmarks a cold-start corpus.

Usage:
    python scripts/batch_csv_loader.py --dir data/samples --topic raw.transactions
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings, subject_for_topic  # noqa: E402
from shared.kafka_io import EventProducer  # noqa: E402
from shared.schema_registry import SchemaRegistryClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("batch_csv_loader")

TOPIC_KEY_FIELD = {
    "raw.events": "device_id",
    "raw.transactions": "customer_id",
    "raw.logs": "service",
}

NUMERIC_FIELDS = {
    "raw.events": ["temperature", "humidity", "vibration", "pressure", "battery_level"],
    "raw.transactions": ["amount"],
    "raw.logs": ["latency_ms", "amount"],
}


def coerce(topic: str, record: dict) -> dict:
    """Convert CSV strings into schema-typed values."""
    for field in NUMERIC_FIELDS.get(topic, []):
        if field in record and record[field] not in (None, ""):
            record[field] = float(record[field]) if field != "latency_ms" else int(record[field])
        elif field in record:
            record[field] = None
    for field in (
        "firmware_version",
        "humidity",
        "vibration",
        "pressure",
        "status",
        "battery_level",
        "user_id",
        "country",
    ):
        if field in record and record[field] == "":
            record[field] = None
    if "timestamp" in record and isinstance(record["timestamp"], str):
        record["timestamp"] = int(float(record["timestamp"]))
    return record


def iter_rows(path: Path):
    if path.suffix.lower() in (".jsonl", ".ndjson"):
        with path.open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    yield json.loads(line)
    else:
        with path.open(newline="", encoding="utf-8") as fh:
            yield from csv.DictReader(fh)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", required=True, help="directory with .csv/.jsonl files")
    parser.add_argument("--topic", required=True, choices=sorted(TOPIC_KEY_FIELD))
    parser.add_argument("--batch-size", type=int, default=1000)
    args = parser.parse_args()

    settings = get_settings()
    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    subject = subject_for_topic(args.topic)
    latest = registry.get_latest(subject)

    producer = EventProducer(settings.kafka_bootstrap, registry)
    producer.bind_subject(subject, latest.schema, latest.schema_id)

    key_field = TOPIC_KEY_FIELD[args.topic]
    total = 0
    start = time.time()
    for path in sorted(Path(args.dir).glob("*")):
        if path.suffix.lower() not in (".csv", ".jsonl", ".ndjson"):
            continue
        for row in iter_rows(path):
            record = coerce(args.topic, dict(row))
            producer.send_avro(args.topic, subject, record, key=str(record.get(key_field, "")))
            total += 1
            if total % args.batch_size == 0:
                producer.flush()
        log.info("loaded %s (%d rows so far)", path.name, total)

    producer.flush()
    elapsed = time.time() - start
    log.info(
        "done: %d rows into %s in %.1fs (%.0f rows/s)",
        total,
        args.topic,
        elapsed,
        total / max(elapsed, 0.001),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
