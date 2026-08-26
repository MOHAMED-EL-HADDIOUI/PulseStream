"""Tests for shared.kafka_io.AvroCodec framing + schema evolution decoding."""

from __future__ import annotations

import json
import struct
from pathlib import Path

import pytest

from shared.kafka_io import AvroCodec

SCHEMAS_DIR = Path(__file__).resolve().parents[1] / "contracts" / "schemas"

EVENT_V1 = json.loads((SCHEMAS_DIR / "Event-v1.avsc").read_text(encoding="utf-8"))
EVENT_V2 = json.loads((SCHEMAS_DIR / "Event-v2.avsc").read_text(encoding="utf-8"))

SCHEMA_V1 = json.dumps(EVENT_V1)
SCHEMA_V2 = json.dumps(EVENT_V2)

RECORD = {
    "event_id": "evt_test00000000000000000000",
    "event_type": "sensor_reading",
    "device_id": "device_0001",
    "timestamp": 1_700_000_000_000,
    "temperature": 42.5,
    "humidity": 51.0,
    "vibration": 2.25,
    "pressure": 101.3,
    "status": None,
}


@pytest.fixture()
def codec():
    return AvroCodec(registry=None)


def test_encode_framing(codec):
    payload = codec.encode(7, SCHEMA_V1, RECORD)
    assert payload[0] == 0x00  # magic byte
    (schema_id,) = struct.unpack(">I", payload[1:5])
    assert schema_id == 7
    assert len(payload) > 5  # magic + id + non-empty Avro body


def test_roundtrip(codec):
    payload = codec.encode(3, SCHEMA_V1, RECORD)
    decoded = codec.decode(payload)
    assert decoded == RECORD


def test_decode_with_reader_v2_defaults_missing_fields(codec):
    """A v1 payload read with the v2 reader schema gets the new nullable
    fields filled with their defaults (None)."""
    payload = codec.encode(3, SCHEMA_V1, RECORD)
    decoded = codec.decode(payload, reader_schema_json=SCHEMA_V2)
    assert decoded["firmware_version"] is None
    assert decoded["battery_level"] is None
    # original fields preserved through the evolution
    assert decoded["event_id"] == RECORD["event_id"]
    assert decoded["temperature"] == RECORD["temperature"]


def test_bad_magic_byte_raises(codec):
    payload = bytearray(codec.encode(3, SCHEMA_V1, RECORD))
    payload[0] = 0x01
    with pytest.raises(ValueError):
        codec.decode(bytes(payload))


def test_short_payload_raises(codec):
    with pytest.raises(ValueError):
        codec.decode(b"\x00\x01")


def test_unknown_schema_id_without_registry_raises(codec):
    payload = codec.encode(99, SCHEMA_V1, RECORD)
    # codec has no registry: cannot resolve the writer schema for id 99
    fresh = AvroCodec(registry=None)
    with pytest.raises(ValueError):
        fresh.decode(payload)


def test_decode_resolves_writer_schema_from_registry(fake_registry):
    from shared.schema_registry import SchemaRegistryClient

    registry = SchemaRegistryClient(fake_registry)
    schema_id = registry.register_schema("raw.events-value", SCHEMA_V1)

    encoder = AvroCodec(registry=None)
    payload = encoder.encode(schema_id, SCHEMA_V1, RECORD)

    decoder = AvroCodec(registry=registry)
    assert decoder.decode(payload) == RECORD
