"""Realtime metric series: /v1/metrics/realtime (Redis + ClickHouse fallback)
and /v1/metrics/device/{device_id} (ClickHouse)."""

from __future__ import annotations

import datetime as dt
import json
import logging
from typing import Any, cast

import redis as redis_lib
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.deps import ChClient, CurrentUser, RedisClient

log = logging.getLogger("pulsestream.api.metrics")
router = APIRouter(tags=["metrics"])

WINDOW_PATTERN = r"^\d+[smh]$"


class MetricPoint(BaseModel):
    window_start: float
    window_end: float
    window_size: str
    region: str
    device_id: str | None = None
    metric_name: str
    metric_value: float
    event_count: int
    late_events: int = 0
    computed_at: float


class RealtimeResponse(BaseModel):
    region: str
    window: str
    source: str
    points: list[MetricPoint]


class DeviceSeriesResponse(BaseModel):
    device_id: str
    window: str
    source: str = "clickhouse"
    points: list[MetricPoint]


def _to_ms(value: Any) -> float:
    """Normalize DateTime64 / datetime / numeric to epoch milliseconds."""
    if isinstance(value, dt.datetime):
        return value.timestamp() * 1000.0
    return float(value)


def _redis_points(
    redis_client: redis_lib.Redis, region: str, window: str, limit: int
) -> list[MetricPoint]:
    """Read the rt:metric:{region}:{window} list (oldest -> newest)."""
    raw = cast("list[str]", redis_client.lrange(f"rt:metric:{region}:{window}", -limit, -1))
    points: list[MetricPoint] = []
    for entry in raw:
        try:
            row = json.loads(entry)
            points.append(MetricPoint(**row))
        except (json.JSONDecodeError, TypeError, ValueError):
            continue
    return points


def _ch_points(ch: Any, where: str, params: dict[str, Any], limit: int) -> list[MetricPoint]:
    sql = f"""
        SELECT window_start, window_end, window_size, region, device_id,
               metric_name, metric_value, event_count, late_events, computed_at
        FROM pulsestream.metrics_realtime FINAL
        WHERE {where}
        ORDER BY window_end DESC
        LIMIT {{limit:Int32}}
    """
    result = ch.query(sql, parameters={**params, "limit": limit})
    points = [
        MetricPoint(
            window_start=_to_ms(row[0]),
            window_end=_to_ms(row[1]),
            window_size=row[2],
            region=row[3],
            device_id=row[4],
            metric_name=row[5],
            metric_value=float(row[6]),
            event_count=int(row[7]),
            late_events=int(row[8]),
            computed_at=_to_ms(row[9]),
        )
        for row in result.result_rows
    ]
    points.sort(key=lambda p: p.window_end)
    return points


@router.get("/metrics/realtime", response_model=RealtimeResponse)
def realtime_metrics(
    region: str = Query("CASA-01", description="Region code, e.g. CASA-01"),
    window: str = Query("5s", pattern=WINDOW_PATTERN, description="5s | 5m | 1h"),
    limit: int = Query(60, ge=1, le=500),
    user: dict = CurrentUser,
    redis_client: redis_lib.Redis = RedisClient,
    ch: Any = ChClient,
) -> RealtimeResponse:
    """Latest windowed metrics. Hot path: Redis list; fallback: ClickHouse."""
    try:
        points = _redis_points(redis_client, region, window, limit)
        if points:
            return RealtimeResponse(region=region, window=window, source="redis", points=points)
    except redis_lib.RedisError as exc:
        log.warning("redis read failed, falling back to ClickHouse: %s", exc)

    try:
        points = _ch_points(
            ch,
            "region = %(region)s AND window_size = %(window)s",
            {"region": region, "window": window},
            limit,
        )
    except Exception as exc:  # noqa: BLE001
        log.error("upstream failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="metric store unavailable (see server logs)"
        ) from exc
    return RealtimeResponse(region=region, window=window, source="clickhouse", points=points)


@router.get("/metrics/device/{device_id}", response_model=DeviceSeriesResponse)
def device_metrics(
    device_id: str,
    window: str = Query("5m", pattern=WINDOW_PATTERN, description="5s | 5m | 1h"),
    limit: int = Query(120, ge=1, le=1000),
    user: dict = CurrentUser,
    ch: Any = ChClient,
) -> DeviceSeriesResponse:
    """Per-device windowed series straight from ClickHouse."""
    try:
        points = _ch_points(
            ch,
            "device_id = %(device_id)s AND window_size = %(window)s",
            {"device_id": device_id, "window": window},
            limit,
        )
    except Exception as exc:  # noqa: BLE001
        log.error("upstream failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="ClickHouse unavailable (see server logs)"
        ) from exc
    return DeviceSeriesResponse(device_id=device_id, window=window, points=points)
