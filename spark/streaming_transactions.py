"""PulseStream Spark Structured Streaming comparison lane.

Consumes the JSON mirror topic ``raw.transactions.spark`` (same shape as the
Transaction Avro schema), computes 1-minute tumbling-window metrics and
publishes them to ``metrics.realtime.spark`` for the Flink-vs-Spark engine
comparison.  A second windowed pipeline keyed by ``customer_id`` detects fraud
suspects (sum(amount) > 5000 or count > 20 within one minute) and writes
``FRAUD_SUSPECT`` alerts directly to ClickHouse ``pulsestream.anomalies``
(HTTP interface) and Postgres ``anomaly_incidents`` (psycopg).

Run inside the compose network (see spark/README.md):

    make run-spark
    # equivalent to:
    docker compose exec spark-master /opt/spark/bin/spark-submit \
        /opt/pulsestream/spark_jobs/streaming_transactions.py

Environment (names fixed in .env.example):
    KAFKA_BOOTSTRAP_SERVERS   default ``kafka:9092``
    CLICKHOUSE_HOST           default ``clickhouse``
    CLICKHOUSE_PORT           default ``8123``
    CLICKHOUSE_DB             default ``pulsestream``
    CLICKHOUSE_USER           default ``default``
    CLICKHOUSE_PASSWORD       default ``clickhouse``
    POSTGRES_HOST             default ``postgres``
    POSTGRES_PORT             default ``5432``
    POSTGRES_USER             default ``pulse``
    POSTGRES_PASSWORD         default ``pulse``
    POSTGRES_DB               default ``pulsestream``
"""

from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("spark-streaming-transactions")

# ---------------------------------------------------------------------------
# Contract constants (docs/DATA_CONTRACTS.md, contracts/topics.yaml)
# ---------------------------------------------------------------------------
SOURCE_TOPIC: str = "raw.transactions.spark"
METRICS_TOPIC: str = "metrics.realtime.spark"
WINDOW_SIZE: str = "1m"
WINDOW_DURATION: str = "1 minute"
EVENT_TIME_LAG: str = "2 minutes"
CHECKPOINT_ROOT: str = "/opt/spark/checkpoints/streaming_transactions"

FRAUD_AMOUNT_THRESHOLD: float = 5000.0
FRAUD_COUNT_THRESHOLD: int = 20

ANOMALY_TYPE: str = "FRAUD_SUSPECT"
SEVERITY: str = "high"

# JSON payload shape mirrors contracts/schemas/Transaction-v1.avsc.
TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("status", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("country", StringType(), True),
        StructField("timestamp", LongType(), True),  # epoch millis UTC
    ]
)


def env(name: str, default: str) -> str:
    """Return an environment variable value or its default."""
    return os.environ.get(name, default)


def build_spark_session() -> SparkSession:
    """Create the SparkSession used by both streaming queries."""
    return (
        SparkSession.builder.appName("pulsestream-streaming-transactions")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.schemaInference", "false")
        .getOrCreate()
    )


def read_transactions(spark: SparkSession) -> DataFrame:
    """Read the JSON mirror topic and parse it with an explicit schema.

    Returns a streaming DataFrame with one column per Transaction field plus
    an ``event_time`` timestamp column derived from the epoch-millis
    ``timestamp`` field (casting the fractional epoch seconds preserves the
    millisecond precision required by the watermark).
    """
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", SOURCE_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("txn")
    ).select("txn.*")
    return parsed.withColumn(
        "event_time", (F.col("timestamp") / F.lit(1000)).cast("timestamp")
    ).withWatermark("event_time", EVENT_TIME_LAG)


def epoch_ms(column: str) -> Any:
    """Convert a timestamp column to epoch milliseconds (long)."""
    return (F.col(column).cast("double") * F.lit(1000)).cast("long")


def windowed_metrics(stream: DataFrame) -> DataFrame:
    """1-minute tumbling window aggregates over the transaction stream."""
    return (
        stream.withColumn("window", F.window("event_time", WINDOW_DURATION))
        .groupBy("window")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)).alias(
                "completed_count"
            ),
            F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias(
                "failed_count"
            ),
            F.sum(
                F.when(F.col("status") == "completed", F.col("amount")).otherwise(0.0)
            ).alias("revenue"),
            F.countDistinct("customer_id").alias("distinct_customers"),
        )
    )


def metrics_sink_df(windowed: DataFrame) -> DataFrame:
    """Shape window aggregates as (key, value) for the Kafka sink.

    The value JSON carries the wide metric columns plus a ``metrics`` array of
    {metric_name, metric_value} rows so downstream consumers can treat it in
    spirit like the WindowMetric contract used by the Flink lane.
    """
    window_key = F.expr(
        "CONCAT('1m_', "
        "DATE_FORMAT(window.start, \"yyyy-MM-dd'T'HH:mm:ss'Z'\"), '_', "
        "DATE_FORMAT(window.end, \"yyyy-MM-dd'T'HH:mm:ss'Z'\"))"
    ).alias("key")

    def metric_row(name: str, column: str) -> Any:
        return F.struct(
            F.lit(name).alias("metric_name"),
            F.col(column).cast("double").alias("metric_value"),
        )

    value = F.to_json(
        F.struct(
            epoch_ms("window.start").alias("window_start"),
            epoch_ms("window.end").alias("window_end"),
            F.lit(WINDOW_SIZE).alias("window_size"),
            window_key,
            F.col("txn_count").cast("long"),
            F.col("completed_count").cast("long"),
            F.col("failed_count").cast("long"),
            F.col("revenue").cast("double"),
            F.col("distinct_customers").cast("long"),
            F.array(
                metric_row("txn_count", "txn_count"),
                metric_row("completed_count", "completed_count"),
                metric_row("failed_count", "failed_count"),
                metric_row("revenue", "revenue"),
                metric_row("distinct_customers", "distinct_customers"),
            ).alias("metrics"),
            epoch_ms("computed_at").alias("computed_at"),
        )
    ).alias("value")

    return windowed.withColumn(
        "computed_at", F.current_timestamp()
    ).select(window_key, value)


def start_metrics_query(spark: SparkSession, stream: DataFrame) -> Any:
    """Start the windowed-metrics -> Kafka streaming query."""
    windowed = windowed_metrics(stream)
    sink_df = metrics_sink_df(windowed)
    return (
        sink_df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("topic", METRICS_TOPIC)
        .option(
            "checkpointLocation",
            CHECKPOINT_ROOT + "/metrics",
        )
        .outputMode("append")
        .queryName("spark-window-metrics")
        .start()
    )


# ---------------------------------------------------------------------------
# Fraud detection
# ---------------------------------------------------------------------------
def fraud_stream(stream: DataFrame) -> DataFrame:
    """1-minute tumbling window per customer, filtered to fraud suspects."""
    return (
        stream.withColumn("window", F.window("event_time", WINDOW_DURATION))
        .groupBy("window", "customer_id")
        .agg(
            F.sum("amount").alias("total_amount"),
            F.count("*").alias("txn_count"),
            F.first("country", ignorenulls=True).alias("country"),
        )
        .filter(
            (F.col("total_amount") > FRAUD_AMOUNT_THRESHOLD)
            | (F.col("txn_count") > FRAUD_COUNT_THRESHOLD)
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "customer_id",
            "total_amount",
            "txn_count",
            "country",
        )
    )


def build_alert(row: Any) -> Dict[str, Any]:
    """Build one FRAUD_SUSPECT alert payload from an aggregated row."""
    window_start: datetime = row["window_start"].replace(tzinfo=timezone.utc)
    window_end: datetime = row["window_end"].replace(tzinfo=timezone.utc)
    details: Dict[str, Any] = {
        "source": "spark-streaming",
        "anomaly_rule": (
            f"sum(amount) > {FRAUD_AMOUNT_THRESHOLD:g} OR "
            f"count > {FRAUD_COUNT_THRESHOLD} in one 1m window"
        ),
        "window_size": WINDOW_SIZE,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "total_amount": float(row["total_amount"] or 0.0),
        "txn_count": int(row["txn_count"]),
        "country": row["country"],
    }
    return {
        "alert_id": "alr_" + uuid.uuid4().hex,
        "anomaly_type": ANOMALY_TYPE,
        "severity": SEVERITY,
        "entity_type": "customer",
        "entity_id": row["customer_id"],
        "region": row["country"],  # transaction lane has no device region; country fills the slot
        "score": float(row["total_amount"] or 0.0),
        "details": details,
        "event_time": window_start,
        "detected_at": datetime.now(timezone.utc),
    }


def insert_clickhouse(alerts: List[Dict[str, Any]]) -> None:
    """INSERT alerts into ClickHouse pulsestream.anomalies via the HTTP API.

    In-cluster ClickHouse serves plain HTTP on port 8123 (opensphere-style
    network boundary is the composition service), so token auth is the
    base64 Basic-header form.
    """
    import base64

    host = env("CLICKHOUSE_HOST", "clickhouse")
    port = env("CLICKHOUSE_PORT", "8123")
    database = env("CLICKHOUSE_DB", "pulsestream")
    user = env("CLICKHOUSE_USER", "default")
    password = env("CLICKHOUSE_PASSWORD", "clickhouse")

    insert_sql = (
        "INSERT INTO anomalies ("
        "alert_id, anomaly_type, severity, entity_type, entity_id, region, "
        "score, details, event_time, detected_at"
        ") FORMAT JSONEachRow"
    )
    lines: List[str] = []
    for alert in alerts:
        record = dict(alert)
        record["details"] = json.dumps(alert["details"])
        record["event_time"] = alert["event_time"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        record["detected_at"] = alert["detected_at"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        lines.append(json.dumps(record))
    body = ("\n".join(lines) + "\n").encode("utf-8")

    headers: Dict[str, str] = {"Content-Type": "application/x-ndjson"}
    auth = None
    if password:
        token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    response = requests.post(
        # nosemgrep: insecure-transport -- in-cluster ClickHouse HTTP endpoint
        f"http://{host}:{port}/",
        params={"database": database, "query": insert_sql},
        data=body,
        headers=headers,
        timeout=30,
    )
    response.raise_for_status()
    logger.info("ClickHouse: inserted %d FRAUD_SUSPECT alert(s)", len(alerts))


def insert_postgres(alerts: List[Dict[str, Any]]) -> None:
    """INSERT alerts into Postgres anomaly_incidents (idempotent by alert_id)."""
    import psycopg
    from psycopg.types.json import Jsonb

    conninfo = (
        f"host={env('POSTGRES_HOST', 'postgres')} "
        f"port={env('POSTGRES_PORT', '5432')} "
        f"dbname={env('POSTGRES_DB', 'pulsestream')} "
        f"user={env('POSTGRES_USER', 'pulse')} "
        f"password={env('POSTGRES_PASSWORD', 'pulse')}"
    )
    sql = (
        "INSERT INTO anomaly_incidents ("
        "alert_id, anomaly_type, severity, entity_type, entity_id, region, "
        "score, details, event_time, detected_at"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (alert_id) DO NOTHING"
    )
    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            for alert in alerts:
                cur.execute(
                    sql,
                    (
                        alert["alert_id"],
                        alert["anomaly_type"],
                        alert["severity"],
                        alert["entity_type"],
                        alert["entity_id"],
                        alert["region"],
                        alert["score"],
                        Jsonb(alert["details"]),
                        alert["event_time"],
                        alert["detected_at"],
                    ),
                )
        conn.commit()
    logger.info("Postgres: upserted %d FRAUD_SUSPECT alert(s)", len(alerts))


def write_fraud_alerts(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink: push fraud alerts to ClickHouse and Postgres."""
    rows = batch_df.collect()
    if not rows:
        return
    alerts = [build_alert(row) for row in rows]
    logger.info(
        "Batch %d: %d fraud suspect(s) detected", batch_id, len(alerts)
    )
    insert_clickhouse(alerts)
    insert_postgres(alerts)


def start_fraud_query(spark: SparkSession, stream: DataFrame) -> Any:
    """Start the fraud-detection streaming query."""
    return (
        fraud_stream(stream)
        .writeStream.foreachBatch(write_fraud_alerts)
        .option("checkpointLocation", CHECKPOINT_ROOT + "/fraud")
        .outputMode("append")
        .queryName("spark-fraud-detection")
        .start()
    )


def main() -> int:
    """Entry point: run both streaming queries until termination."""
    spark = build_spark_session()
    queries: List[Any] = []
    try:
        stream = read_transactions(spark)
        queries.append(start_metrics_query(spark, stream))
        queries.append(start_fraud_query(spark, stream))
        logger.info(
            "Streaming queries started (%s -> %s, fraud -> ClickHouse+Postgres)",
            SOURCE_TOPIC,
            METRICS_TOPIC,
        )
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Interrupt received, shutting down...")
    finally:
        for query in queries:
            try:
                query.stop()
            except Exception:  # noqa: BLE001 - best-effort clean shutdown
                logger.exception("Failed to stop query cleanly")
        spark.stop()
        logger.info("Spark session stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
