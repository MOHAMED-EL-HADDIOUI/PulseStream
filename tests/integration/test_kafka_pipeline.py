"""Integration test: Kafka produce/consume round-trip (needs docker).

Uses testcontainers KafkaContainer (confluentinc/cp-kafka:7.6.0):
* create the topic via shared.kafka_io.ensure_topics
* produce one valid Confluent-framed Avro record and one malformed payload
* consume both with shared.kafka_io.EventConsumer
* assert the valid record decodes through the Avro framing
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

pytest.importorskip("testcontainers", reason="testcontainers not installed (requirements-dev.txt)")

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_V1_PATH = REPO_ROOT / "contracts" / "schemas" / "Event-v1.avsc"

TOPIC = "it.raw.events"

VALID_RECORD = {
    "event_id": "evt_it0000000000000000000001",
    "event_type": "sensor_reading",
    "device_id": "device_0001",
    "timestamp": 1_700_000_000_000,
    "temperature": 21.5,
    "humidity": 40.0,
    "vibration": 1.0,
    "pressure": 100.0,
    "status": None,
}
MALFORMED_PAYLOAD = b"\x07broken-not-avro"


def _consume_n(bootstrap: str, topic: str, n: int, timeout_s: float = 90.0):
    """Consume n messages on a worker thread so the poll loop (which never
    terminates on its own for either kafka backend) cannot hang the suite."""
    import threading

    from shared.kafka_io import EventConsumer

    received: list[tuple[str, str | None, bytes]] = []
    errors: list[BaseException] = []

    def run() -> None:
        consumer = EventConsumer(
            bootstrap, group_id="it-pipeline-test", topics=[topic], auto_offset_reset="earliest"
        )
        try:
            for topic_name, key, _headers, payload in consumer.messages(timeout=1.0):
                received.append((topic_name, key, payload))
                if len(received) >= n:
                    return
        except BaseException as exc:  # noqa: BLE001 - surface in the main thread
            errors.append(exc)
        finally:
            consumer.close()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout_s)
    if thread.is_alive():
        pytest.fail(f"consumer did not receive {n} messages within {timeout_s}s")
    if errors:
        raise errors[0]
    return received


def test_produce_consume_roundtrip():
    from testcontainers.kafka import KafkaContainer

    from shared.kafka_io import AvroCodec, EventProducer, ensure_topics, wait_for_kafka

    with KafkaContainer("confluentinc/cp-kafka:7.6.0") as kafka:
        bootstrap = kafka.get_bootstrap_server()
        wait_for_kafka(bootstrap)
        ensure_topics(bootstrap, [{"name": TOPIC, "partitions": 3, "replication_factor": 1}])

        schema_json = SCHEMA_V1_PATH.read_text(encoding="utf-8")
        producer = EventProducer(bootstrap)
        producer.bind_subject(f"{TOPIC}-value", schema_json, schema_id=1)
        producer.send_avro(TOPIC, f"{TOPIC}-value", VALID_RECORD, key=VALID_RECORD["device_id"])
        producer.send_raw(TOPIC, MALFORMED_PAYLOAD)
        producer.flush(30)

        received = _consume_n(bootstrap, TOPIC, 2)
        assert len(received) == 2, f"expected 2 messages, got {len(received)}"

        payloads = {p for _t, _k, p in received}
        assert MALFORMED_PAYLOAD in payloads, "malformed record must still be delivered as-is"

        framed = [p for p in payloads if p != MALFORMED_PAYLOAD]
        assert len(framed) == 1
        codec = AvroCodec(registry=None)
        decoded = codec.decode(framed[0])
        assert decoded == VALID_RECORD

        keys = {k for _t, k, _p in received if k}
        assert keys == {"device_0001"}
