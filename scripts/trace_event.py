"""Trace one canary event through the whole pipeline and record evidence.

Produces a single uniquely-tagged Avro event to raw.events, then polls every
downstream lane until it appears (or times out):

    producer -> Kafka(raw.events) -> Flink(validated/enriched)
             -> Iceberg(bronze/silver via Trino) -> ClickHouse(events_wide)

Writes artifacts/validation/e2e-trace.json. Usage:

    python scripts/trace_event.py [--wait 180]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

import requests  # noqa: E402

from shared.config import get_settings  # noqa: E402
from shared.kafka_io import EventConsumer, EventProducer  # noqa: E402
from shared.schema_registry import SchemaRegistryClient  # noqa: E402
from shared.ulid import ulid  # noqa: E402


def _ch_query(sql: str) -> str:
    return requests.post(
        "http://localhost:8123/",
        params={"query": sql, "default_format": "JSONCompactEachRow"},
        timeout=10,
    ).text.strip()


def scan_kafka_topic(settings, topic: str, want_id: str, timeout_s: float) -> dict | None:
    """Consume from earliest and look for event_id in decoded Avro payloads."""
    consumer = EventConsumer(
        settings.kafka_bootstrap,
        group_id=f"trace-{topic}-{int(time.time())}",
        topics=[topic],
        auto_offset_reset="earliest",
    )
    deadline = time.monotonic() + timeout_s
    seen = 0
    try:
        while time.monotonic() < deadline:
            for _topic, _key, record, _raw in consumer.messages(timeout=1.0):
                seen += 1
                if record.get("event_id") == want_id:
                    return {"found": True, "records_scanned": seen, "record": _jsonable(record)}
    finally:
        consumer.close()
    return None


def _jsonable(obj):
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, datetime):
        return obj.isoformat()
    return obj


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=180.0, help="max wait for full trace")
    args = parser.parse_args(argv)

    settings = get_settings()
    registry = SchemaRegistryClient(settings.schema_registry_ccompat)
    schema_event = registry.get_latest("raw.events-value")

    event_id = f"evt_trace_{ulid()}"
    device_id = "device_000042"
    event_time = datetime.now(UTC)
    produced_at = time.time()

    record = {
        "event_id": event_id,
        "event_type": "sensor_reading",
        "device_id": device_id,
        "timestamp": int(event_time.timestamp() * 1000),
        "temperature": 21.5,
        "humidity": 44.0,
        "vibration": 2.2,
        "pressure": 101.3,
        "status": None,
    }
    producer = EventProducer(settings.kafka_bootstrap, registry)
    producer.bind_subject("raw.events-value", schema_event.schema, schema_event.schema_id)
    producer.send_avro("raw.events", "raw.events-value", record, key=device_id)
    producer.flush()
    print(f"produced {event_id} to raw.events at {event_time.isoformat()}")

    result: dict = {
        "event_id": event_id,
        "device_id": device_id,
        "event_time": event_time.isoformat(),
        "produced_at": datetime.fromtimestamp(produced_at, UTC).isoformat(),
        "lanes": {},
    }

    deadline = time.monotonic() + args.wait

    # 1. Kafka downstream lanes (Avro scan)
    for topic in ("validated.events", "enriched.events"):
        remaining = max(5.0, deadline - time.monotonic())
        hit = scan_kafka_topic(settings, topic, event_id, remaining)
        lane = {"reached": bool(hit)}
        if hit:
            rec = hit["record"]
            lane["records_scanned"] = hit["records_scanned"]
            lane["ingested_at"] = rec.get("ingested_at")
            if rec.get("ingested_at"):
                ing = rec["ingested_at"]
                if isinstance(ing, (int, float)):
                    lag = ing / (1000 if ing > 1e12 else 1) - produced_at
                    lane["produce_to_lane_sec"] = round(lag, 3)
        result["lanes"][f"kafka:{topic}"] = lane
        print(f"  kafka:{topic}: {'FOUND' if hit else 'not seen'}")

    # 2. Iceberg via Trino (bronze + silver)
    import trino

    for table in ("iceberg.bronze.raw_events", "iceberg.silver.enriched_events"):
        lane: dict = {"reached": False}
        while time.monotonic() < deadline:
            try:
                conn = trino.dbapi.connect(host="localhost", port=8083, user="pulse")
                cur = conn.cursor()
                cur.execute(
                    f"SELECT event_id, event_time, ingested_at FROM {table} "
                    f"WHERE event_id = '{event_id}'"
                )
                rows = cur.fetchall()
                conn.close()
                if rows:
                    lane = {
                        "reached": True,
                        "row": [str(x) for x in rows[0]],
                        "produce_to_iceberg_sec": round(time.time() - produced_at, 1),
                    }
                    break
            except Exception as exc:  # noqa: BLE001
                lane["error"] = f"{type(exc).__name__}: {exc}"[:160]
            time.sleep(5)
        result["lanes"][f"iceberg:{table}"] = lane
        print(f"  iceberg:{table}: {'FOUND' if lane['reached'] else 'not seen'}")

    # 3. ClickHouse events_wide
    lane = {"reached": False}
    while time.monotonic() < deadline:
        rows = _ch_query(
            "SELECT event_id, toString(event_time), toString(ingested_at) "
            f"FROM pulsestream.events_wide WHERE event_id = '{event_id}'"
        )
        if rows:
            lane = {
                "reached": True,
                "row": json.loads(rows.splitlines()[0]),
                "produce_to_clickhouse_sec": round(time.time() - produced_at, 1),
            }
            break
        time.sleep(5)
    result["lanes"]["clickhouse:events_wide"] = lane
    print(f"  clickhouse:events_wide: {'FOUND' if lane['reached'] else 'not seen'}")

    result["full_trace"] = all(lane.get("reached") for lane in result["lanes"].values())
    out = REPO_ROOT / "artifacts" / "validation" / "e2e-trace.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"\nfull trace: {'YES' if result['full_trace'] else 'NO'} -> {out}")
    return 0 if result["full_trace"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
