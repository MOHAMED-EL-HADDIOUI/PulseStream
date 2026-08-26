"""GET /v1/overview -- KPI snapshot for the dashboard landing page."""

from __future__ import annotations

import logging
import time
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from api.deps import ChClient, CurrentUser, get_app_settings, pg_query

log = logging.getLogger("pulsestream.api.overview")
router = APIRouter(tags=["overview"])

# Sink consumer groups whose lag we surface (see api/sink_service.py).
LAG_GROUPS: tuple[str, ...] = (
    "dlq-sink",
    "ops-api-sink",
    "alerts-api-sink",
    "events-api-sink",
)


class KafkaLag(BaseModel):
    group: str
    lag: int | None = None
    error: str | None = None


class Overview(BaseModel):
    events_per_sec: float
    active_devices: int
    open_anomalies_1h: int
    quality_score: float | None = None
    kafka_consumer_lag: list[KafkaLag]
    pipeline_latency_sec: float | None = None
    generated_at: float


def _events_per_sec(ch: Any) -> float:
    """Sum event_count of the last 60s of 5s windows, divided by 60."""
    try:
        rows = ch.query(
            """
            SELECT sum(event_count) AS events
            FROM pulsestream.metrics_realtime FINAL
            WHERE window_size = '5s'
              AND window_end >= now64(3) - INTERVAL 60 SECOND
            """
        ).result_rows
        events = float(rows[0][0] or 0) if rows else 0.0
        return round(events / 60.0, 2)
    except Exception as exc:  # noqa: BLE001 - non-fatal KPI
        log.warning("events/sec from ClickHouse failed: %s", exc)
        return 0.0


def _pipeline_latency(ch: Any) -> float | None:
    """max(computed_at - window_end) over recent windows, in seconds."""
    try:
        rows = ch.query(
            """
            SELECT max(toUnixTimestamp64(computed_at) - toUnixTimestamp64(window_end)) / 1000.0
            FROM pulsestream.metrics_realtime FINAL
            WHERE computed_at >= now64(3) - INTERVAL 5 MINUTE
            """
        ).result_rows
        if not rows or rows[0][0] is None:
            return None
        return round(float(rows[0][0]), 3)
    except Exception as exc:  # noqa: BLE001 - non-fatal KPI
        log.warning("pipeline latency from ClickHouse failed: %s", exc)
        return None


_lag_cache: dict[str, Any] = {"at": 0.0, "value": None}
LAG_CACHE_SECONDS = 5.0


def _consumer_lag() -> list[KafkaLag]:
    """Sum of (end offset - committed offset) per sink consumer group.

    Cached briefly: building a Kafka AdminClient + two admin calls per
    request is far too heavy for the dashboard's 5s polling.
    """
    now = time.monotonic()
    if _lag_cache["value"] is not None and now - _lag_cache["at"] < LAG_CACHE_SECONDS:
        return _lag_cache["value"]
    out: list[KafkaLag] = []
    try:
        from confluent_kafka import OFFSET_END, TopicPartition
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": get_app_settings().kafka_bootstrap})
        committed = admin.list_consumer_group_offsets(list(LAG_GROUPS))
        for group, partitions in committed.items():
            try:
                if partitions is None:
                    out.append(KafkaLag(group=group, lag=None, error="no committed offsets"))
                    continue
                tps = [TopicPartition(p.topic, p.partition) for p in partitions]
                ends = admin.list_offsets(
                    [TopicPartition(p.topic, p.partition, OFFSET_END) for p in tps]
                )
                total = 0
                for tp in tps:
                    end_tp = ends[(tp.topic, tp.partition)]
                    committed_tp = next(
                        (
                            p
                            for p in partitions
                            if p.topic == tp.topic and p.partition == tp.partition
                        ),
                        None,
                    )
                    committed_off = committed_tp.offset if committed_tp else 0
                    if committed_off < 0:
                        committed_off = 0
                    total += max(end_tp.offset - committed_off, 0)
                out.append(KafkaLag(group=group, lag=total))
            except Exception as exc:  # noqa: BLE001 - per group
                out.append(KafkaLag(group=group, lag=None, error=str(exc)))
    except Exception as exc:  # noqa: BLE001 - kafka unreachable
        log.warning("consumer lag lookup failed: %s", exc)
        for group in LAG_GROUPS:
            out.append(KafkaLag(group=group, lag=None, error=str(exc)))
    _lag_cache["at"] = now
    _lag_cache["value"] = out
    return out


@router.get("/overview", response_model=Overview)
def get_overview(user: dict = CurrentUser, ch: Any = ChClient) -> Overview:
    """KPI snapshot: throughput, fleet size, anomalies, quality, lag, latency."""
    try:
        devices = pg_query("SELECT count(*) AS n FROM dim_devices WHERE is_active")
        anomalies = pg_query(
            "SELECT count(*) AS n FROM anomaly_incidents WHERE detected_at >= now() - interval '1 hour'"
        )
        quality = pg_query("SELECT avg(score) AS s FROM quality_scores")
    except Exception as exc:  # noqa: BLE001
        log.error("postgres failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc

    quality_score = quality[0]["s"] if quality else None
    return Overview(
        events_per_sec=_events_per_sec(ch),
        active_devices=int(devices[0]["n"]),
        open_anomalies_1h=int(anomalies[0]["n"]),
        quality_score=round(float(quality_score), 4) if quality_score is not None else None,
        kafka_consumer_lag=_consumer_lag(),
        pipeline_latency_sec=_pipeline_latency(ch),
        generated_at=round(time.time(), 3),
    )
