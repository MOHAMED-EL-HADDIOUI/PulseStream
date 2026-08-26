"""WebSocket /v1/ws/stream -- 2s metrics ticks + pushed alert frames.

Auth: JWT passed as the `token` query parameter (browsers cannot set headers
on WebSocket upgrades). Frames:
    {"type": "metrics", "region": ..., "window": ..., "points": [...]}
    {"type": "alert", ...alert payload...}
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import queue
import threading
from typing import Any, cast

import jwt
import redis as redis_lib
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from api.deps import get_app_settings
from shared.config import Settings
from shared.security import decode_token

log = logging.getLogger("pulsestream.api.ws")
router = APIRouter(tags=["websocket"])

TICK_SECONDS = 2.0
ALERTS_CHANNEL = "alerts:live"
REGIONS = ("CASA-01", "CASA-02", "RBAT-01", "TNGR-01", "AGDR-01")
DEFAULT_WINDOW = "5s"


def _authenticate(token: str | None, settings: Settings) -> dict[str, Any] | None:
    """Validate the ?token= JWT; returns the claims or None when invalid."""
    if not token:
        return None
    try:
        claims = decode_token(token, settings.api_jwt_secret)
    except jwt.PyJWTError:
        return None
    if claims.get("role") not in ("viewer", "operator", "admin"):
        return None
    return claims


def _latest_metrics(redis_client: redis_lib.Redis) -> dict[str, Any]:
    """Latest 5s window per region from the rt:metric:* lists."""
    points: list[dict[str, Any]] = []
    for region in REGIONS:
        raw = cast(list[str], redis_client.lrange(f"rt:metric:{region}:{DEFAULT_WINDOW}", -1, -1))
        for entry in raw:
            try:
                points.append(json.loads(entry))
            except json.JSONDecodeError:
                continue
    return {
        "type": "metrics",
        "window": DEFAULT_WINDOW,
        "generated_at": dt.datetime.now(dt.UTC).isoformat(),
        "points": points,
    }


def _spawn_alert_pump(redis_url: str, inbox: queue.Queue[str], stop: threading.Event) -> None:
    """Subscribe to alerts:live in a thread so the loop never blocks."""

    def _run() -> None:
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
                    pass
        except Exception as exc:  # noqa: BLE001
            log.warning("ws alert pump failed: %s", exc)
        finally:
            try:
                if pubsub is not None:
                    pubsub.close()
                if client is not None:
                    client.close()
            except Exception:  # noqa: BLE001
                pass

    import threading

    threading.Thread(target=_run, name="ws-alerts-pump", daemon=True).start()


@router.websocket("/ws/stream")
async def ws_stream(websocket: WebSocket, token: str | None = None) -> None:
    settings = get_app_settings()
    claims = _authenticate(token, settings)
    if claims is None:
        await websocket.close(code=4401)
        return

    await websocket.accept()
    alerts: queue.Queue[str] = queue.Queue(maxsize=256)
    stop = threading.Event()
    _spawn_alert_pump(settings.redis_url, alerts, stop)

    redis_client = redis_lib.Redis.from_url(settings.redis_url, decode_responses=True)
    try:
        while True:
            # Drain any queued alerts first (non-blocking).
            drained = 0
            while drained < 16:
                try:
                    raw = alerts.get_nowait()
                except queue.Empty:
                    break
                payload = json.loads(raw) if _is_json(raw) else {"raw": raw}
                frame = {"type": "alert"}
                frame.update(payload if isinstance(payload, dict) else {"data": payload})
                await websocket.send_text(json.dumps(frame))
                drained += 1

            # Metrics tick every 2s (best effort; Redis hiccup skips a frame).
            try:
                frame = await asyncio.to_thread(_latest_metrics, redis_client)
                await websocket.send_text(json.dumps(frame))
            except redis_lib.RedisError as exc:
                log.warning("ws metrics tick skipped: %s", exc)

            await asyncio.sleep(TICK_SECONDS)
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        stop.set()
        try:
            redis_client.close()
        except Exception:  # noqa: BLE001
            pass
        if websocket.client_state == WebSocketState.CONNECTED:
            try:
                await websocket.close()
            except Exception:  # noqa: BLE001
                pass


def _is_json(raw: str) -> bool:
    try:
        json.loads(raw)
        return True
    except json.JSONDecodeError:
        return False
