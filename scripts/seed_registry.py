"""Seed PostgreSQL: DDL + device registry + demo users + lineage + baselines.

This script is the SINGLE OWNER of the Postgres DDL (see docs/DATA_CONTRACTS.md §4).
Idempotent: safe to run repeatedly (upserts).
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared import db  # noqa: E402
from shared.config import get_settings  # noqa: E402
from shared.security import hash_password  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("seed_registry")

DDL = """
CREATE TABLE IF NOT EXISTS dim_devices (
    device_id        TEXT PRIMARY KEY,
    region           TEXT NOT NULL,
    device_type      TEXT NOT NULL,
    firmware_version TEXT,
    installed_at     TIMESTAMPTZ,
    is_active        BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS users (
    username      TEXT PRIMARY KEY,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quality_results (
    id            BIGSERIAL PRIMARY KEY,
    run_id        TEXT NOT NULL,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    dataset       TEXT NOT NULL,
    check_name    TEXT NOT NULL,
    status        TEXT NOT NULL,
    metric        DOUBLE PRECISION,
    threshold     DOUBLE PRECISION,
    details       JSONB,
    UNIQUE (run_id, dataset, check_name)
);
CREATE TABLE IF NOT EXISTS quality_scores (
    dataset       TEXT PRIMARY KEY,
    score         DOUBLE PRECISION NOT NULL,
    checks_total  INT NOT NULL,
    checks_passed INT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS anomaly_incidents (
    alert_id      TEXT PRIMARY KEY,
    anomaly_type  TEXT NOT NULL,
    severity      TEXT NOT NULL,
    entity_type   TEXT NOT NULL,
    entity_id     TEXT NOT NULL,
    region        TEXT,
    score         DOUBLE PRECISION,
    details       JSONB,
    event_time    TIMESTAMPTZ NOT NULL,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS lineage_edges (
    upstream    TEXT NOT NULL,
    downstream  TEXT NOT NULL,
    job         TEXT NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'derives',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (upstream, downstream, job)
);
CREATE TABLE IF NOT EXISTS dlq_records (
    dlq_id         TEXT PRIMARY KEY,
    source_topic   TEXT NOT NULL,
    original_key   TEXT,
    failure_stage  TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    details        JSONB,
    payload        TEXT,
    failed_at      TIMESTAMPTZ NOT NULL,
    reprocessed_at TIMESTAMPTZ,
    reprocessed_by TEXT
);
"""

DEMO_USERS = [
    ("admin", "pulse-admin", "admin"),
    ("operator", "pulse-operator", "operator"),
    ("viewer", "pulse-viewer", "viewer"),
]

REGIONS = ["CASA-01", "CASA-02", "RBAT-01", "TNGR-01", "AGDR-01"]
DEVICE_TYPES = ["sensor", "sensor", "sensor", "actuator", "gateway"]
FIRMWARES = ["4.6.2", "4.7.0", "4.7.1", "5.0.0"]

LINEAGE_EDGES = [
    # ingestion
    ("service:payment-service", "kafka:raw.transactions", "payment-service", "emits"),
    ("service:sensor-fleet", "kafka:raw.events", "sensor-producer", "emits"),
    ("service:app-logs", "kafka:raw.logs", "log-producer", "emits"),
    # streaming lanes
    ("kafka:raw.events", "kafka:validated.events", "flink-validate", "filters"),
    ("kafka:raw.events", "kafka:dead-letter.events", "flink-validate", "filters"),
    ("postgres:dim_devices", "kafka:enriched.events", "flink-enrich", "serves"),
    ("kafka:validated.events", "kafka:enriched.events", "flink-enrich", "derives"),
    ("kafka:enriched.events", "kafka:metrics.realtime", "flink-aggregate", "aggregates"),
    ("kafka:enriched.events", "kafka:alerts.anomalies", "flink-cep", "derives"),
    ("kafka:enriched.events", "kafka:alerts.anomalies", "ml-scorer", "derives"),
    ("kafka:raw.transactions", "kafka:raw.transactions.spark", "transaction-producer", "mirrors"),
    (
        "kafka:raw.transactions.spark",
        "kafka:metrics.realtime.spark",
        "spark-streaming",
        "aggregates",
    ),
    # lakehouse
    ("kafka:validated.events", "iceberg:bronze.raw_events", "flink-sink", "derives"),
    ("kafka:raw.transactions", "iceberg:bronze.raw_transactions", "flink-sink", "derives"),
    ("kafka:raw.logs", "iceberg:bronze.raw_logs", "flink-sink", "derives"),
    ("iceberg:bronze.raw_events", "iceberg:silver.enriched_events", "spark-compaction", "derives"),
    (
        "iceberg:bronze.raw_transactions",
        "iceberg:silver.transactions",
        "spark-compaction",
        "derives",
    ),
    ("iceberg:bronze.raw_logs", "iceberg:silver.logs", "spark-compaction", "derives"),
    ("iceberg:silver.enriched_events", "dbt:gold.device_metrics_hourly", "dbt_run", "aggregates"),
    ("iceberg:silver.enriched_events", "dbt:gold.region_metrics_hourly", "dbt_run", "aggregates"),
    ("iceberg:silver.transactions", "dbt:gold.daily_revenue", "dbt_run", "aggregates"),
    ("iceberg:silver.enriched_events", "dbt:gold.anomaly_summary_daily", "dbt_run", "aggregates"),
    # serving
    ("kafka:metrics.realtime", "clickhouse:pulsestream.metrics_realtime", "api-sink", "derives"),
    ("kafka:alerts.anomalies", "clickhouse:pulsestream.anomalies", "api-sink", "derives"),
    ("kafka:alerts.anomalies", "postgres:anomaly_incidents", "api-sink", "derives"),
    ("kafka:dead-letter.events", "postgres:dlq_records", "api-sink", "derives"),
    ("clickhouse:pulsestream.metrics_realtime", "api:/v1/metrics/realtime", "api", "serves"),
    ("postgres:anomaly_incidents", "api:/v1/anomalies", "api", "serves"),
    ("postgres:lineage_edges", "api:/v1/lineage/trace", "api", "serves"),
    ("api:/v1/metrics/realtime", "dashboard:overview", "dashboard", "serves"),
    ("api:/v1/anomalies", "dashboard:anomalies", "dashboard", "serves"),
    ("api:/v1/quality/scores", "dashboard:quality", "dashboard", "serves"),
    ("api:/v1/lineage/trace", "dashboard:lineage", "dashboard", "serves"),
]


def seed_devices(count: int) -> None:
    random.seed(42)  # deterministic registry across runs
    rows = []
    for i in range(1, count + 1):
        rows.append(
            (
                f"device_{i:04d}",
                random.choice(REGIONS),
                random.choice(DEVICE_TYPES),
                random.choice(FIRMWARES),
            )
        )
    db.executemany(
        """
        INSERT INTO dim_devices (device_id, region, device_type, firmware_version, installed_at)
        VALUES (%s, %s, %s, %s, now())
        ON CONFLICT (device_id) DO UPDATE SET
            region = EXCLUDED.region,
            device_type = EXCLUDED.device_type,
            firmware_version = EXCLUDED.firmware_version,
            updated_at = now()
        """,
        rows,
    )
    log.info("upserted %d devices", len(rows))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--devices", type=int, default=get_settings().device_count)
    args = parser.parse_args()

    db.execute(DDL)
    log.info("DDL applied")

    for username, password, role in DEMO_USERS:
        db.execute(
            """
            INSERT INTO users (username, password_hash, role) VALUES (%s, %s, %s)
            ON CONFLICT (username) DO UPDATE SET password_hash = EXCLUDED.password_hash,
                                                 role = EXCLUDED.role
            """,
            (username, hash_password(password), role),
        )
    log.info("seeded %d demo users", len(DEMO_USERS))

    seed_devices(args.devices)

    db.executemany(
        """
        INSERT INTO lineage_edges (upstream, downstream, job, kind)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (upstream, downstream, job) DO UPDATE SET updated_at = now()
        """,
        LINEAGE_EDGES,
    )
    log.info("upserted %d lineage edges", len(LINEAGE_EDGES))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
