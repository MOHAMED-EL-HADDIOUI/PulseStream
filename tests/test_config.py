"""Tests for shared.config: env overrides, topic contract, subject naming."""

from __future__ import annotations

import os

import pytest
import yaml

from shared.config import Settings, Topics, subject_for_topic

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_defaults_when_env_unset(monkeypatch):
    for var in (
        "KAFKA_BOOTSTRAP_SERVERS_HOST",
        "SCHEMA_REGISTRY_URL_HOST",
        "POSTGRES_PORT",
        "API_PORT",
        "PRODUCER_RATE",
        "MALFORMED_RATIO",
    ):
        monkeypatch.delenv(var, raising=False)
    s = Settings()
    assert s.kafka_bootstrap == "localhost:9094"
    assert s.schema_registry_url == "http://localhost:8085"
    assert s.postgres_port == 5432
    assert s.api_port == 8002
    assert s.producer_rate == 200
    assert s.malformed_ratio == pytest.approx(0.002)


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "broker-1:19092")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("API_JWT_SECRET", "s3cret")
    monkeypatch.setenv("PRODUCER_RATE", "1234")
    monkeypatch.setenv("MALFORMED_RATIO", "0.25")
    s = Settings()  # fresh instance: defaults are evaluated at construction
    assert s.kafka_bootstrap == "broker-1:19092"
    assert s.postgres_port == 5433
    assert s.api_jwt_secret == "s3cret"
    assert s.producer_rate == 1234
    assert s.malformed_ratio == pytest.approx(0.25)


def test_derived_dsn_and_urls(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "u")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p")
    monkeypatch.setenv("POSTGRES_HOST", "db.internal")
    monkeypatch.setenv("POSTGRES_PORT", "6432")
    monkeypatch.setenv("POSTGRES_DB", "pulse")
    monkeypatch.setenv("CLICKHOUSE_HOST", "ch.internal")
    monkeypatch.setenv("CLICKHOUSE_PORT", "18123")
    s = Settings()
    assert s.postgres_dsn == "postgresql://u:p@db.internal:6432/pulse"
    assert s.clickhouse_http_url == "http://ch.internal:18123"


def test_schema_registry_ccompat_suffix(monkeypatch):
    monkeypatch.setenv("SCHEMA_REGISTRY_URL_HOST", "http://registry:8085")
    s = Settings()
    assert s.schema_registry_ccompat == "http://registry:8085/apis/ccompat/v6"

    # already-suffixed base URL is not double-suffixed
    monkeypatch.setenv("SCHEMA_REGISTRY_URL_HOST", "http://apicurio:8085/apis/ccompat/v6")
    assert Settings().schema_registry_ccompat == "http://apicurio:8085/apis/ccompat/v6"


def test_topics_all_matches_contract_yaml():
    """Topics.all() must be exactly the set declared in contracts/topics.yaml."""
    path = os.path.join(REPO_ROOT, "contracts", "topics.yaml")
    with open(path, encoding="utf-8") as fh:
        contract = yaml.safe_load(fh)
    yaml_names = {t["name"] for t in contract["topics"]}
    assert set(Topics.all()) == yaml_names


def test_subject_for_topic():
    assert subject_for_topic("raw.events") == "raw.events-value"
    assert subject_for_topic("alerts.anomalies") == "alerts.anomalies-value"
    assert subject_for_topic("dead-letter.events") == "dead-letter.events-value"
