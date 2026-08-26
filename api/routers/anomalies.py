"""Anomaly endpoints: history query (Postgres) + SSE live feed (Redis pubsub)."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import queue
import threading
from typing import Any, cast

import redis as redis_lib
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sse_starlette.sse import EventSourceResponse

from api.deps import CurrentUser, RedisClient, get_app_settings, pg_query

log = logging.getLogger("pulsestream.api.anomalies")
router = APIRouter(tags=["anomalies"])

ALERTS_CHANNEL = "alerts:live"


class AnomalyOut(BaseModel):
    alert_id: str
    anomaly_type: str
    severity: str
    entity_type: str
    entity_id: str
    region: str | None = None
    score: float | None = None
    details: dict[str, Any] | None = None
    event_time: dt.datetime
    detected_at: dt.datetime


class AnomalyPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[AnomalyOut]


def _to_payload(row: dict[str, Any]) -> dict[str, Any]:
    details = row.get("details")
    if isinstance(details, str):
        try:
            details = json.loads(details)
        except json.JSONDecodeError:
            details = {"raw": details}
    return {
        **row,
        "details": details,
        "event_time": row["event_time"],
        "detected_at": row["detected_at"],
    }


@router.get("/anomalies", response_model=AnomalyPage)
def list_anomalies(
    since: dt.datetime | None = Query(
        None, description="Only anomalies detected after this time (ISO 8601)"
    ),
    type: str | None = Query(None, alias="type", description="e.g. SENSOR_SPIKE, ML_ANOMALY"),
    severity: str | None = Query(None, description="low | medium | high | critical"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    user: dict = CurrentUser,
) -> AnomalyPage:
    """Paginated anomaly history from Postgres `anomaly_incidents`."""
    clauses: list[str] = []
    params: list[Any] = []
    if since is not None:
        clauses.append("detected_at >= %s")
        params.append(since)
    if type is not None:
        clauses.append("anomaly_type = %s")
        params.append(type)
    if severity is not None:
        clauses.append("severity = %s")
        params.append(severity)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    try:
        total_rows = pg_query(f"SELECT count(*) AS n FROM anomaly_incidents {where}", tuple(params))
        rows = pg_query(
            f"""
            SELECT alert_id, anomaly_type, severity, entity_type, entity_id,
                   region, score, details, event_time, detected_at
            FROM anomaly_incidents {where}
            ORDER BY detected_at DESC
            LIMIT %s OFFSET %s
            """,
            tuple(params + [limit, offset]),
        )
    except Exception as exc:  # noqa: BLE001
        log.error("upstream failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    return AnomalyPage(
        total=int(total_rows[0]["n"]),
        limit=limit,
        offset=offset,
        items=[AnomalyOut(**_to_payload(row)) for row in rows],
    )


async def _alert_stream(redis_url: str):
    """Async SSE generator backed by a Redis-pubsub reader thread.

    The subscription runs in its own thread pushing into a bounded queue so
    the event loop is never blocked; messages are awaited via to_thread.
    """
    inbox: queue.Queue[str] = queue.Queue(maxsize=256)
    stop = threading.Event()
    state: dict[str, Any] = {"error": None}

    def _subscribe() -> None:
        client: redis_lib.Redis | None = None
        pubsub = None
        try:
            client = redis_lib.Redis.from_url(redis_url, decode_responses=True)
            pubsub = client.pubsub()
            pubsub.subscribe(ALERTS_CHANNEL)
            while not stop.is_set():
                msg = pubsub.get_message(timeout=1.0)
                if msg is None or msg.get("type") != "message":
                    continue
                try:
                    inbox.put_nowait(msg["data"])
                except queue.Full:
                    pass  # drop under backpressure; history endpoint covers gaps
        except Exception as exc:  # noqa: BLE001
            log.error("sse alert subscription failed: %s", exc)
            state["error"] = type(exc).__name__
        finally:
            try:
                if pubsub is not None:
                    pubsub.close()
                if client is not None:
                    client.close()
            except Exception:  # noqa: BLE001
                pass

    worker = threading.Thread(target=_subscribe, name="sse-alerts-sub", daemon=True)
    worker.start()
    try:
        while True:
            if state["error"] is not None:
                yield {
                    "event": "error",
                    "data": json.dumps({"detail": "alert stream failed (see server logs)"}),
                }
                return
            try:
                data = await asyncio.to_thread(inbox.get, True, 1.0)
            except queue.Empty:
                continue
            yield {"event": "alert", "data": data}
    finally:
        stop.set()


@router.get("/anomalies/live")
async def live_anomalies(user: dict = CurrentUser) -> EventSourceResponse:
    """Server-Sent Events feed of new alerts (Redis channel alerts:live)."""
    return EventSourceResponse(_alert_stream(get_app_settings().redis_url), ping=15)


@router.get("/anomalies/entity/{entity_id}")
def latest_for_entity(
    entity_id: str, user: dict = CurrentUser, redis_client: redis_lib.Redis = RedisClient
):
    """Latest cached alert for one entity (Redis key rt:anomaly:{entity_id})."""
    try:
        raw = cast(str, redis_client.get(f"rt:anomaly:{entity_id}"))
    except redis_lib.RedisError as exc:
        log.error("upstream failure: %s", exc)
        raise HTTPException(status_code=503, detail="Redis unavailable (see server logs)") from exc
    if raw is None:
        raise HTTPException(status_code=404, detail="No cached alert for this entity")
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"raw": raw}
