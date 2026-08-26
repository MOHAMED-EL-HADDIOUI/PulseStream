"""Create Iceberg schemas + bronze/silver tables through Trino (idempotent).

Also initializes the Iceberg JDBC catalog metadata tables in Postgres, which
Trino's jdbc-catalog connector requires to already exist.

Gold schema/tables are owned by dbt; this script only creates the schema so
dbt's first run starts clean.

Uses the `trino` python client against TRINO_URL_HOST with TRINO_USER.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

import trino

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bootstrap_iceberg")

STATEMENTS: list[str] = [
    "CREATE SCHEMA IF NOT EXISTS iceberg.bronze",
    "CREATE SCHEMA IF NOT EXISTS iceberg.silver",
    "CREATE SCHEMA IF NOT EXISTS iceberg.gold",
    """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_events (
        event_id         VARCHAR,
        event_type       VARCHAR,
        device_id        VARCHAR,
        region           VARCHAR,
        event_time       TIMESTAMP(3),
        temperature      DOUBLE,
        humidity         DOUBLE,
        vibration        DOUBLE,
        pressure         DOUBLE,
        status           VARCHAR,
        firmware_version VARCHAR,
        battery_level    DOUBLE,
        ingested_at      TIMESTAMP(3),
        kafka_topic      VARCHAR,
        kafka_partition  INTEGER,
        kafka_offset     BIGINT
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_transactions (
        transaction_id VARCHAR, customer_id VARCHAR, amount DOUBLE, currency VARCHAR,
        status VARCHAR, payment_method VARCHAR, country VARCHAR,
        event_time TIMESTAMP(3), ingested_at TIMESTAMP(3)
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.raw_logs (
        log_id VARCHAR, service VARCHAR, level VARCHAR, message VARCHAR,
        user_id VARCHAR, country VARCHAR, amount DOUBLE, latency_ms BIGINT,
        event_time TIMESTAMP(3), ingested_at TIMESTAMP(3)
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg.silver.enriched_events (
        event_id         VARCHAR,
        event_type       VARCHAR,
        device_id        VARCHAR,
        region           VARCHAR,
        device_type      VARCHAR,
        firmware_version VARCHAR,
        event_time       TIMESTAMP(3),
        temperature      DOUBLE,
        humidity         DOUBLE,
        vibration        DOUBLE,
        pressure         DOUBLE,
        status           VARCHAR,
        ingested_at      TIMESTAMP(3),
        enriched_at      TIMESTAMP(3)
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg.silver.transactions (
        transaction_id VARCHAR, customer_id VARCHAR, amount DOUBLE, currency VARCHAR,
        status VARCHAR, payment_method VARCHAR, country VARCHAR,
        event_time TIMESTAMP(3)
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg.silver.logs (
        log_id VARCHAR, service VARCHAR, level VARCHAR, message VARCHAR,
        user_id VARCHAR, country VARCHAR, amount DOUBLE, latency_ms BIGINT,
        event_time TIMESTAMP(3)
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(event_time)'])
    """,
]


# Trino's Iceberg JDBC catalog requires its metadata tables to already exist
# in the backing Postgres database (the connector does not create them). This
# is the canonical Iceberg JDBC catalog schema, idempotent via IF NOT EXISTS.
JDBC_CATALOG_DDL: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS iceberg_tables (
        catalog_name           VARCHAR(255) NOT NULL,
        table_namespace        VARCHAR(255) NOT NULL,
        table_name             VARCHAR(255) NOT NULL,
        metadata_location      VARCHAR(1000),
        previous_metadata_location VARCHAR(1000),
        table_owner            VARCHAR(255),
        PRIMARY KEY (catalog_name, table_namespace, table_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
        catalog_name VARCHAR(255) NOT NULL,
        namespace    VARCHAR(255) NOT NULL,
        property_key VARCHAR(255) NOT NULL,
        property_value VARCHAR(1000),
        PRIMARY KEY (catalog_name, namespace, property_key)
    )
    """,
]


def ensure_jdbc_catalog_metadata(settings) -> None:
    """Create the Iceberg JDBC catalog metadata tables in Postgres (idempotent)."""
    import psycopg2

    conn = psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        dbname=settings.postgres_db,
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            for ddl in JDBC_CATALOG_DDL:
                cur.execute(ddl)
        conn.commit()
    finally:
        conn.close()
    log.info("ok: iceberg JDBC catalog metadata tables ensured in postgres")


def wait_for_trino(conn_factory, attempts: int = 30, delay: float = 3.0) -> None:
    for attempt in range(attempts):
        try:
            conn_factory().execute("SELECT 1").fetchall()
            return
        except Exception:  # noqa: BLE001
            if attempt == attempts - 1:
                raise
            log.info("Trino not ready, retrying (%d/%d)...", attempt + 1, attempts)
            time.sleep(delay)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default=None)
    args = parser.parse_args()

    settings = get_settings()
    ensure_jdbc_catalog_metadata(settings)
    url = (args.trino_url or settings.trino_url).removeprefix("http://").removeprefix("https://")
    host, _, port = url.partition(":")

    def conn_factory():
        conn = trino.dbapi.connect(
            host=host, port=int(port or 8080), user=settings.trino_user, catalog="iceberg"
        )
        return conn.cursor()

    log.info("waiting for Trino at %s:%s ...", host, port or 8080)
    wait_for_trino(conn_factory)

    for sql in STATEMENTS:
        cursor = conn_factory()
        cursor.execute(sql.strip())
        cursor.fetchall()
        first_line = sql.strip().splitlines()[0]
        log.info("ok: %s", first_line)

    cursor = conn_factory()
    cursor.execute("SHOW TABLES FROM iceberg.bronze")
    tables = [row[0] for row in cursor.fetchall()]
    log.info("bronze tables: %s", tables)
    cursor = conn_factory()
    cursor.execute("SHOW TABLES FROM iceberg.silver")
    log.info("silver tables: %s", [row[0] for row in cursor.fetchall()])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
