"""PulseStream Spark batch compaction: bronze -> silver (Iceberg).

Deduplicates the append-only bronze layer into the silver layer with
idempotent MERGE statements against the ``lakehouse`` Iceberg catalog.  The
catalog is configured as a JDBC catalog backed by the same PostgreSQL
database that Trino's ``iceberg`` catalog uses, so Spark and Trino see
exactly the same tables and metadata.

Merges performed:
    bronze.raw_events        -> silver.enriched_events  (by event_id, keep
                              max ingested_at, enriched with Postgres
                              dim_devices region/device_type/firmware_version)
    bronze.raw_transactions  -> silver.transactions      (by transaction_id)
    bronze.raw_logs          -> silver.logs              (by log_id)

The job is safe to re-run: MERGE upserts keep the newest ingested row per
natural key, so identical re-runs are no-ops on the data.

Submit inside the compose network (see spark/README.md):

    docker compose exec spark-master /opt/spark/bin/spark-submit \
        --jars /opt/pulsestream/jars/postgresql-42.7.3.jar \
        /opt/pulsestream/spark_jobs/batch_compaction.py

Environment (names fixed in .env.example):
    POSTGRES_HOST / POSTGRES_PORT / POSTGRES_DB / POSTGRES_USER / POSTGRES_PASSWORD
    AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY   (MinIO S3 credentials)
"""

from __future__ import annotations

import logging
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("spark-batch-compaction")


def env(name: str, default: str) -> str:
    """Return an environment variable value or its default."""
    return os.environ.get(name, default)


def jdbc_url() -> str:
    """Postgres JDBC URL for dim_devices and the Iceberg JDBC catalog."""
    host = env("POSTGRES_HOST", "postgres")
    port = env("POSTGRES_PORT", "5432")
    database = env("POSTGRES_DB", "pulsestream")
    return f"jdbc:postgresql://{host}:{port}/{database}"


def build_spark_session() -> SparkSession:
    """SparkSession configured for the shared Iceberg JDBC catalog."""
    builder = SparkSession.builder.appName("pulsestream-batch-compaction")
    builder.config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    builder.config(
        "spark.sql.catalog.lakehouse",
        "org.apache.iceberg.spark.SparkCatalog",
    )
    builder.config(
        "spark.sql.catalog.lakehouse.catalog-impl",
        "org.apache.iceberg.jdbc.JdbcCatalog",
    )
    builder.config("spark.sql.catalog.lakehouse.uri", jdbc_url())
    builder.config(
        "spark.sql.catalog.lakehouse.jdbc.user", env("POSTGRES_USER", "pulse")
    )
    builder.config(
        "spark.sql.catalog.lakehouse.jdbc.password", env("POSTGRES_PASSWORD", "pulse")
    )
    builder.config(
        "spark.sql.catalog.lakehouse.warehouse", "s3://pulse-stream/warehouse"
    )
    builder.config(
        "spark.sql.catalog.lakehouse.io-impl",
        "org.apache.iceberg.aws.s3.S3FileIO",
    )
    builder.config(
        "spark.sql.catalog.lakehouse.s3.endpoint", env("MINIO_ENDPOINT", "http://minio:9000")
    )
    builder.config(
        "spark.sql.catalog.lakehouse.s3.access-key-id",
        env("AWS_ACCESS_KEY_ID", "pulsestream"),
    )
    builder.config(
        "spark.sql.catalog.lakehouse.s3.secret-access-key",
        env("AWS_SECRET_ACCESS_KEY", "pulsestream-secret"),
    )
    builder.config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    builder.config("spark.sql.session.timeZone", "UTC")
    return builder.getOrCreate()


def load_dim_devices(spark: SparkSession) -> DataFrame:
    """Read the device registry from Postgres via JDBC."""
    properties = {
        "user": env("POSTGRES_USER", "pulse"),
        "password": env("POSTGRES_PASSWORD", "pulse"),
        "driver": "org.postgresql.Driver",
    }
    return spark.read.jdbc(
        url=jdbc_url(), table="dim_devices", properties=properties
    ).select("device_id", "region", "device_type", "firmware_version")


def dedup_latest(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per natural key: the one with the max ingested_at."""
    window = Window.partitionBy(key).orderBy(F.col("ingested_at").desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def merge_enriched_events(
    spark: SparkSession, dim_devices: DataFrame
) -> tuple[int, int, int]:
    """MERGE bronze.raw_events -> silver.enriched_events by event_id."""
    bronze = spark.table("lakehouse.bronze.raw_events")
    source_count = bronze.count()

    latest = dedup_latest(bronze, "event_id")
    enriched = (
        latest.alias("b")
        .join(F.broadcast(dim_devices.alias("d")), "device_id", how="left")
        .select(
            F.col("b.event_id"),
            F.col("b.event_type"),
            F.col("b.device_id"),
            F.coalesce(F.col("d.region"), F.lit("UNKNOWN")).alias("region"),
            F.col("d.device_type").alias("device_type"),
            F.coalesce(F.col("d.firmware_version"), F.col("b.firmware_version")).alias(
                "firmware_version"
            ),
            F.col("b.event_time"),
            F.col("b.temperature"),
            F.col("b.humidity"),
            F.col("b.vibration"),
            F.col("b.pressure"),
            F.col("b.status"),
            F.col("b.ingested_at"),
            F.current_timestamp().alias("enriched_at"),
        )
    )
    dedup_count = enriched.count()
    enriched.createOrReplaceTempView("compaction_events_src")

    spark.sql(
        """
        MERGE INTO lakehouse.silver.enriched_events t
        USING compaction_events_src s
        ON t.event_id = s.event_id
        WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET
            t.event_type = s.event_type,
            t.device_id = s.device_id,
            t.region = s.region,
            t.device_type = s.device_type,
            t.firmware_version = s.firmware_version,
            t.event_time = s.event_time,
            t.temperature = s.temperature,
            t.humidity = s.humidity,
            t.vibration = s.vibration,
            t.pressure = s.pressure,
            t.status = s.status,
            t.ingested_at = s.ingested_at,
            t.enriched_at = s.enriched_at
        WHEN NOT MATCHED THEN INSERT (
            event_id, event_type, device_id, region, device_type,
            firmware_version, event_time, temperature, humidity, vibration,
            pressure, status, ingested_at, enriched_at
        ) VALUES (
            s.event_id, s.event_type, s.device_id, s.region, s.device_type,
            s.firmware_version, s.event_time, s.temperature, s.humidity,
            s.vibration, s.pressure, s.status, s.ingested_at, s.enriched_at
        )
        """
    )
    merged_count = spark.sql(
        "SELECT COUNT(*) AS c FROM lakehouse.silver.enriched_events"
    ).collect()[0]["c"]
    return source_count, dedup_count, merged_count


def merge_simple(
    spark: SparkSession,
    bronze_table: str,
    silver_table: str,
    key: str,
    view_name: str,
) -> tuple[int, int, int]:
    """MERGE dedup for raw_transactions / raw_logs by their natural key."""
    bronze = spark.table(f"lakehouse.{bronze_table}")
    source_count = bronze.count()
    latest = dedup_latest(bronze, key).drop("ingested_at")
    dedup_count = latest.count()
    latest.createOrReplaceTempView(view_name)

    spark.sql(
        f"""
        MERGE INTO lakehouse.{silver_table} t
        USING {view_name} s
        ON t.{key} = s.{key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    merged_count = spark.sql(
        f"SELECT COUNT(*) AS c FROM lakehouse.{silver_table}"
    ).collect()[0]["c"]
    return source_count, dedup_count, merged_count


def main() -> int:
    """Run all three MERGE compactions and log per-table counts."""
    spark = build_spark_session()
    try:
        for table in (
            "lakehouse.bronze.raw_events",
            "lakehouse.bronze.raw_transactions",
            "lakehouse.bronze.raw_logs",
            "lakehouse.silver.enriched_events",
            "lakehouse.silver.transactions",
            "lakehouse.silver.logs",
        ):
            if not spark.catalog.tableExists(table):
                logger.error(
                    "Table %s does not exist - run `make iceberg-ddl` first",
                    table,
                )
                return 1

        dim_devices = load_dim_devices(spark)
        logger.info("Loaded dim_devices: %d rows", dim_devices.count())

        events = merge_enriched_events(spark, dim_devices)
        logger.info(
            "enriched_events: bronze=%d deduped=%d silver_total=%d", *events
        )

        transactions = merge_simple(
            spark,
            "bronze.raw_transactions",
            "silver.transactions",
            "transaction_id",
            "compaction_txn_src",
        )
        logger.info(
            "transactions: bronze=%d deduped=%d silver_total=%d", *transactions
        )

        logs = merge_simple(
            spark,
            "bronze.raw_logs",
            "silver.logs",
            "log_id",
            "compaction_logs_src",
        )
        logger.info("logs: bronze=%d deduped=%d silver_total=%d", *logs)

        logger.info("Batch compaction completed successfully")
        return 0
    except Exception:
        logger.exception("Batch compaction failed")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
