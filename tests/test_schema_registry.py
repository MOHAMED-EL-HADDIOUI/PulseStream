"""Tests for shared.schema_registry against the in-process fake registry."""

from __future__ import annotations

import json

import pytest

from shared.schema_registry import SchemaRegistryClient, SchemaRegistryError

SCHEMA_V1 = json.dumps(
    {
        "type": "record",
        "name": "Event",
        "namespace": "io.pulsestream.events",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "device_id", "type": "string"},
            {"name": "timestamp", "type": "long"},
        ],
    }
)

# adds a nullable field with default -> BACKWARD compatible
SCHEMA_V2 = json.dumps(
    {
        "type": "record",
        "name": "Event",
        "namespace": "io.pulsestream.events",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "device_id", "type": "string"},
            {"name": "timestamp", "type": "long"},
            {"name": "firmware_version", "type": ["null", "string"], "default": None},
        ],
    }
)

# renames device_id -> serial_number -> incompatible
SCHEMA_RENAMED = json.dumps(
    {
        "type": "record",
        "name": "Event",
        "namespace": "io.pulsestream.events",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "serial_number", "type": "string"},
            {"name": "timestamp", "type": "long"},
        ],
    }
)

# drops timestamp -> incompatible
SCHEMA_REMOVED = json.dumps(
    {
        "type": "record",
        "name": "Event",
        "namespace": "io.pulsestream.events",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "device_id", "type": "string"},
        ],
    }
)

SUBJECT = "raw.events-value"


@pytest.fixture()
def client(fake_registry):
    return SchemaRegistryClient(fake_registry)


def test_register_and_list_versions(client):
    id1 = client.register_schema(SUBJECT, SCHEMA_V1)
    id2 = client.register_schema(SUBJECT, SCHEMA_V2)
    assert isinstance(id1, int) and isinstance(id2, int)
    assert id2 != id1
    assert client.list_versions(SUBJECT) == [1, 2]


def test_register_is_idempotent(client):
    id1 = client.register_schema(SUBJECT, SCHEMA_V1)
    id_again = client.register_schema(SUBJECT, SCHEMA_V1)
    assert id1 == id_again
    assert client.list_versions(SUBJECT) == [1]


def test_get_latest(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    client.register_schema(SUBJECT, SCHEMA_V2)
    latest = client.get_latest(SUBJECT)
    assert latest.version == 2
    assert json.loads(latest.schema) == json.loads(SCHEMA_V2)


def test_get_by_id(client):
    id1 = client.register_schema(SUBJECT, SCHEMA_V1)
    id2 = client.register_schema(SUBJECT, SCHEMA_V2)
    assert json.loads(client.get_schema_by_id(id1)) == json.loads(SCHEMA_V1)
    assert json.loads(client.get_schema_by_id(id2)) == json.loads(SCHEMA_V2)


def test_get_specific_version(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    client.register_schema(SUBJECT, SCHEMA_V2)
    v1 = client.get_version(SUBJECT, 1)
    assert v1.version == 1
    assert json.loads(v1.schema) == json.loads(SCHEMA_V1)


def test_list_subjects(client):
    client.register_schema("raw.events-value", SCHEMA_V1)
    client.register_schema("raw.logs-value", SCHEMA_V1)
    assert set(client.list_subjects()) == {"raw.events-value", "raw.logs-value"}


def test_set_compatibility(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    client.set_compatibility(SUBJECT, "BACKWARD")  # no exception


def test_compatibility_accepts_added_nullable_field(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    assert client.test_compatibility(SUBJECT, SCHEMA_V2) is True


def test_compatibility_rejects_renamed_field(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    assert client.test_compatibility(SUBJECT, SCHEMA_RENAMED) is False


def test_compatibility_rejects_removed_field(client):
    client.register_schema(SUBJECT, SCHEMA_V1)
    assert client.test_compatibility(SUBJECT, SCHEMA_REMOVED) is False


def test_missing_subject_raises(client):
    with pytest.raises(SchemaRegistryError):
        client.get_latest("no-such-subject-value")


def test_missing_schema_id_raises(client):
    with pytest.raises(SchemaRegistryError):
        client.get_schema_by_id(9999)
