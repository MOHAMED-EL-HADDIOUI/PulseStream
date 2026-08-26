"""Kafka helpers: producers/consumers with Confluent wire format (Avro + magic byte).

Wire format (Confluent standard, understood by Apicurio ccompat too):
    byte 0        magic = 0x00
    bytes 1..5    schema id (big-endian uint32)
    bytes 5..     Avro binary payload

`confluent-kafka` is the preferred transport when installed; otherwise we
fall back to `kafka-python`. Both are in requirements.txt - the fallback
exists so unit tests run without librdkafka builds.
"""

from __future__ import annotations

import io
import json
import logging
import struct
import time
from collections.abc import Callable, Iterator
from typing import Any

from shared.schema_registry import SchemaRegistryClient

try:  # prefer the C-based client
    from confluent_kafka import Consumer as _CKConsumer
    from confluent_kafka import Producer as _CKProducer
    from confluent_kafka import TopicPartition

    _HAVE_CONFLUENT = True
except ImportError:  # pragma: no cover - depends on environment
    _CKConsumer = _CKProducer = TopicPartition = None  # type: ignore[assignment]
    _HAVE_CONFLUENT = False

try:
    from avro.io import BinaryDecoder, BinaryEncoder, DatumReader, DatumWriter
    from avro.schema import parse as parse_avro

    _HAVE_AVRO = True
except ImportError:  # pragma: no cover
    _HAVE_AVRO = False

log = logging.getLogger("pulsestream.kafka")

MAGIC_BYTE = 0


# ---------------------------------------------------------------------------
# Avro codec
# ---------------------------------------------------------------------------
class AvroCodec:
    """Encode/decode dicts against an Avro schema (with schema-id framing)."""

    def __init__(self, registry: SchemaRegistryClient | None = None) -> None:
        if not _HAVE_AVRO:
            raise RuntimeError("the `avro` package is required for Avro codecs")
        self.registry = registry
        self._writers: dict[str, Any] = {}
        self._readers: dict[tuple[str, str], Any] = {}
        self._schema_cache: dict[int, str] = {}

    def _writer_for(self, schema_json: str) -> Any:
        if schema_json not in self._writers:
            self._writers[schema_json] = DatumWriter(parse_avro(schema_json))
        return self._writers[schema_json]

    def _reader_for(self, writer_schema_json: str, reader_schema_json: str | None = None) -> Any:
        key = (writer_schema_json, reader_schema_json or writer_schema_json)
        if key not in self._readers:
            writer = parse_avro(writer_schema_json)
            reader = parse_avro(reader_schema_json) if reader_schema_json else writer
            self._readers[key] = DatumReader(writer, reader)
        return self._readers[key]

    def encode(self, schema_id: int, schema_json: str, record: dict) -> bytes:
        # a codec that encodes with id N can decode that id without a registry
        self._schema_cache.setdefault(schema_id, schema_json)
        buf = io.BytesIO()
        buf.write(struct.pack(">bI", MAGIC_BYTE, schema_id))
        self._writer_for(schema_json).write(record, BinaryEncoder(buf))
        return buf.getvalue()

    def decode(self, payload: bytes, reader_schema_json: str | None = None) -> dict:
        if len(payload) < 5 or payload[0] != MAGIC_BYTE:
            raise ValueError("payload is not Confluent-framed Avro")
        (schema_id,) = struct.unpack(">I", payload[1:5])
        writer_schema = self._schema_cache.get(schema_id)
        if writer_schema is None:
            if self.registry is None:
                raise ValueError(f"unknown schema id {schema_id} and no registry configured")
            writer_schema = self.registry.get_schema_by_id(schema_id)
            self._schema_cache[schema_id] = writer_schema
        reader = self._reader_for(writer_schema, reader_schema_json)
        return reader.read(BinaryDecoder(io.BytesIO(payload[5:])))


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------
class EventProducer:
    """Producer with Avro framing, retries and delivery-error surfacing."""

    def __init__(
        self,
        bootstrap_servers: str,
        registry: SchemaRegistryClient | None = None,
        linger_ms: int = 5,
        client_id: str = "pulsestream-producer",
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.codec = AvroCodec(registry) if _HAVE_AVRO else None
        self._schema_ids: dict[str, int] = {}
        self._schema_jsons: dict[str, str] = {}
        self.errors: list[str] = []
        if _HAVE_CONFLUENT:
            self._impl = _CKProducer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "linger.ms": linger_ms,
                    "client.id": client_id,
                    "acks": "all",
                    "message.send.max.retries": 2147483647,
                    "retry.backoff.ms": 100,
                }
            )
            self._backend = "confluent-kafka"
        else:
            from kafka import KafkaProducer  # type: ignore[import-untyped]

            self._impl = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                acks="all",
                client_id=client_id,
            )
            self._backend = "kafka-python"
        log.info("producer backend=%s bootstrap=%s", self._backend, bootstrap_servers)

    def bind_subject(self, subject: str, schema_json: str, schema_id: int) -> None:
        self._schema_ids[subject] = schema_id
        self._schema_jsons[subject] = schema_json

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.errors.append(str(err))

    def send_avro(self, topic: str, subject: str, record: dict, key: str | None = None) -> None:
        if self.codec is None:
            raise RuntimeError("avro package not installed")
        payload = self.codec.encode(self._schema_ids[subject], self._schema_jsons[subject], record)
        key_bytes = key.encode() if key else None
        if _HAVE_CONFLUENT:
            self._impl.produce(topic, value=payload, key=key_bytes, on_delivery=self._on_delivery)
        else:
            self._impl.send(topic, value=payload, key=key_bytes)

    def send_json(self, topic: str, record: dict, key: str | None = None) -> None:
        """Plain-JSON lane (used by the Spark comparison pipeline)."""
        payload = json.dumps(record, separators=(",", ":")).encode()
        key_bytes = key.encode() if key else None
        if _HAVE_CONFLUENT:
            self._impl.produce(topic, value=payload, key=key_bytes, on_delivery=self._on_delivery)
        else:
            self._impl.send(topic, value=payload, key=key_bytes)

    def send_raw(self, topic: str, payload: bytes, key: str | None = None) -> None:
        """Send pre-broken bytes (chaos/malformed-payload injection)."""
        key_bytes = key.encode() if key else None
        if _HAVE_CONFLUENT:
            self._impl.produce(topic, value=payload, key=key_bytes, on_delivery=self._on_delivery)
        else:
            self._impl.send(topic, value=payload, key=key_bytes)

    def flush(self, timeout: float = 10.0) -> None:
        if _HAVE_CONFLUENT:
            self._impl.flush(timeout)
        else:
            self._impl.flush()

    def poll(self, timeout: float = 0.0) -> int:
        if _HAVE_CONFLUENT:
            return self._impl.poll(timeout)
        return 0


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------
class EventConsumer:
    """Consumer that yields (topic, key, headers, payload_bytes) tuples."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        auto_offset_reset: str = "earliest",
        max_poll_records: int = 500,
    ) -> None:
        self.topics = topics
        if _HAVE_CONFLUENT:
            self._impl = _CKConsumer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "group.id": group_id,
                    "auto.offset.reset": auto_offset_reset,
                    "enable.auto.commit": True,
                    "max.poll.interval.ms": 300000,
                    # Flink sinks commit transactionally (EXACTLY_ONCE); only
                    # read records from committed transactions.
                    "isolation.level": "read_committed",
                }
            )
            self._impl.subscribe(topics)
            self._backend = "confluent-kafka"
        else:
            from kafka import KafkaConsumer  # type: ignore[import-untyped]

            self._impl = KafkaConsumer(
                *topics,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                auto_offset_reset=auto_offset_reset,
                enable_auto_commit=True,
                max_poll_records=max_poll_records,
                isolation_level="read_committed",
            )
            self._backend = "kafka-python"

    def messages(self, timeout: float = 1.0) -> Iterator[tuple[str, str | None, dict, bytes]]:
        if _HAVE_CONFLUENT:
            while True:
                msg = self._impl.poll(timeout)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("consumer error: %s", msg.error())
                    continue
                headers = dict(msg.headers() or {})
                yield msg.topic(), msg.key().decode() if msg.key() else None, headers, msg.value()
        else:
            for msg in self._impl:  # type: ignore[union-attr]
                headers = dict(msg.headers or [])
                yield msg.topic, msg.key.decode() if msg.key else None, headers, msg.value

    def close(self) -> None:
        self._impl.close()


def wait_for_kafka(bootstrap_servers: str, attempts: int = 30, delay: float = 2.0) -> None:
    """Block until the broker accepts metadata requests."""
    for attempt in range(attempts):
        try:
            if _HAVE_CONFLUENT:
                from confluent_kafka.admin import AdminClient

                admin = AdminClient({"bootstrap.servers": bootstrap_servers})
                md = admin.list_topics(timeout=5)
                if md.brokers:
                    return
            else:
                from kafka import KafkaAdminClient  # type: ignore[import-untyped]

                KafkaAdminClient(bootstrap_servers=bootstrap_servers).close()
                return
        except Exception:  # noqa: BLE001 - any failure means "not ready yet"
            if attempt == attempts - 1:
                raise
            time.sleep(delay)


def ensure_topics(
    bootstrap_servers: str, topics: list[dict[str, Any]], timeout: float = 10.0
) -> None:
    """Create topics if missing (idempotent). Each entry:
    {"name": str, "partitions": int, "replication_factor": int, "config": dict}.
    """
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=timeout).topics)
    to_create = [t for t in topics if t["name"] not in existing]
    if not to_create:
        log.info("all %d topics already exist", len(topics))
        return
    futures = admin.create_topics(
        [
            NewTopic(
                t["name"],
                num_partitions=int(t.get("partitions", 3)),
                replication_factor=int(t.get("replication_factor", 1)),
                config={k: str(v) for k, v in (t.get("config") or {}).items()},
            )
            for t in to_create
        ]
    )
    for name, future in futures.items():
        future.result()  # raises on failure
        log.info("created topic %s", name)


# Convenience re-export so callers can do `from shared.kafka_io import retry`
def retry(fn: Callable[[], Any], attempts: int = 5, delay: float = 1.0) -> Any:
    last: Exception | None = None
    for attempt in range(attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(delay * (attempt + 1))
    raise RuntimeError("retry budget exhausted") from last
