"""Central configuration.

Every setting comes from environment variables (see .env.example).
Names are part of the platform contract - do not rename without updating
docker-compose.yml, the Dockerfiles and docs/DATA_CONTRACTS.md together.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


@dataclass(frozen=True)
class Settings:
    # Kafka
    kafka_bootstrap: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS_HOST", "localhost:9094")
    )
    schema_registry_url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL_HOST", "http://localhost:8085")
    )

    # Postgres
    postgres_host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    postgres_port: int = field(default_factory=lambda: _int("POSTGRES_PORT", 5432))
    postgres_user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "pulse"))
    postgres_password: str = field(default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "pulse"))
    postgres_db: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "pulsestream"))

    # ClickHouse
    clickhouse_host: str = field(default_factory=lambda: os.getenv("CLICKHOUSE_HOST", "localhost"))
    clickhouse_port: int = field(default_factory=lambda: _int("CLICKHOUSE_PORT", 8123))
    clickhouse_db: str = field(default_factory=lambda: os.getenv("CLICKHOUSE_DB", "pulsestream"))
    clickhouse_user: str = field(default_factory=lambda: os.getenv("CLICKHOUSE_USER", "default"))
    clickhouse_password: str = field(
        default_factory=lambda: os.getenv("CLICKHOUSE_PASSWORD", "clickhouse")
    )

    # Redis / feature store
    redis_url: str = field(
        default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0")
    )
    feature_store_url: str = field(
        default_factory=lambda: os.getenv("FEATURE_STORE_URL", "http://localhost:8001")
    )

    # Trino
    trino_url: str = field(
        default_factory=lambda: os.getenv("TRINO_URL_HOST", "http://localhost:8083")
    )
    trino_user: str = field(default_factory=lambda: os.getenv("TRINO_USER", "pulse"))

    # MinIO / S3 (Iceberg warehouse)
    minio_endpoint: str = field(
        default_factory=lambda: os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    )
    aws_access_key_id: str = field(
        default_factory=lambda: os.getenv("AWS_ACCESS_KEY_ID", "pulsestream")
    )
    aws_secret_access_key: str = field(
        default_factory=lambda: os.getenv("AWS_SECRET_ACCESS_KEY", "pulsestream-secret")
    )
    aws_region: str = field(default_factory=lambda: os.getenv("AWS_REGION", "us-east-1"))

    # API
    api_port: int = field(default_factory=lambda: _int("API_PORT", 8002))
    api_jwt_secret: str = field(
        default_factory=lambda: os.getenv("API_JWT_SECRET", "change-me-in-production")
    )

    # MLflow
    mlflow_tracking_uri: str = field(
        default_factory=lambda: os.getenv("MLFLOW_TRACKING_URI_HOST", "http://localhost:5001")
    )

    # Producer knobs
    producer_rate: int = field(default_factory=lambda: _int("PRODUCER_RATE", 200))
    device_count: int = field(default_factory=lambda: _int("DEVICE_COUNT", 500))
    malformed_ratio: float = field(default_factory=lambda: _float("MALFORMED_RATIO", 0.002))
    schema_violation_ratio: float = field(
        default_factory=lambda: _float("SCHEMA_VIOLATION_RATIO", 0.002)
    )
    duplicate_ratio: float = field(default_factory=lambda: _float("DUPLICATE_RATIO", 0.004))
    late_event_ratio: float = field(default_factory=lambda: _float("LATE_EVENT_RATIO", 0.01))
    out_of_order_ratio: float = field(default_factory=lambda: _float("OUT_OF_ORDER_RATIO", 0.02))

    @property
    def schema_registry_ccompat(self) -> str:
        """Confluent-compatible REST endpoint (Apicurio ccompat v6 API)."""
        base = self.schema_registry_url.rstrip("/")
        if base.endswith("/apis/ccompat/v6"):
            return base
        return f"{base}/apis/ccompat/v6"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def clickhouse_http_url(self) -> str:
        return f"http://{self.clickhouse_host}:{self.clickhouse_port}"


def get_settings() -> Settings:
    return Settings()


# Topic names - single source of truth, mirrored in contracts/topics.yaml
class Topics:
    RAW_EVENTS = "raw.events"
    RAW_TRANSACTIONS = "raw.transactions"
    RAW_TRANSACTIONS_SPARK = "raw.transactions.spark"
    RAW_LOGS = "raw.logs"
    VALIDATED_EVENTS = "validated.events"
    ENRICHED_EVENTS = "enriched.events"
    METRICS_REALTIME = "metrics.realtime"
    METRICS_REALTIME_SPARK = "metrics.realtime.spark"
    ALERTS_ANOMALIES = "alerts.anomalies"
    DEAD_LETTER = "dead-letter.events"

    @classmethod
    def all(cls) -> list[str]:
        return [
            cls.RAW_EVENTS,
            cls.RAW_TRANSACTIONS,
            cls.RAW_TRANSACTIONS_SPARK,
            cls.RAW_LOGS,
            cls.VALIDATED_EVENTS,
            cls.ENRICHED_EVENTS,
            cls.METRICS_REALTIME,
            cls.METRICS_REALTIME_SPARK,
            cls.ALERTS_ANOMALIES,
            cls.DEAD_LETTER,
        ]


# Registry / subject naming
def subject_for_topic(topic: str) -> str:
    """raw.events -> raw.events-value (Confluent topic-name strategy)."""
    return f"{topic}-value"
