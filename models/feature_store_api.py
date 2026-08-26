"""Feature store API (contract section 8): serves device feature hashes.

The feature extractor (``models/feature_extractor.py``) writes the
``feat:device:{device_id}`` Redis hashes from ``enriched.events``; this small
FastAPI app only reads them back out:

    GET /health                       -> redis reachability
    GET /features/device/{device_id}  -> contract section 8 feature JSON

Runs under the ``feature-store`` compose service (port 8001) next to the
extractor. The ML scorer bypasses this API and reads Redis directly for
sub-millisecond lookups (see DATA_CONTRACTS section 8).

Metrics (Prometheus, default port 9108, override
``FEATURE_STORE_API_METRICS_PORT``):
    pulse_feature_store_requests_total{result}  lookups served by outcome
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any, cast

import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from shared.config import get_settings
from shared.metrics import Counter, start_http_server

log = logging.getLogger("pulsestream.models.feature_store")

METRICS_PORT = 9108
REDIS_KEY_PREFIX = "feat:device:"

features_served_total = Counter(
    "pulse_feature_store_requests_total", "Feature lookups served", ("result",)
)


def _redis() -> redis.Redis:
    settings = get_settings()
    return redis.Redis.from_url(settings.redis_url, socket_timeout=5)


def _coerce(value: bytes | str) -> int | float | str:
    """Hash values are stored as strings by the extractor; restore numbers."""
    text = value.decode() if isinstance(value, bytes) else str(value)
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return text


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    try:
        start_http_server(int(os.getenv("FEATURE_STORE_API_METRICS_PORT", str(METRICS_PORT))))
    except OSError as exc:
        log.warning("could not bind metrics port: %s", exc)
    log.info("feature store API listening on :8001")
    yield


app = FastAPI(title="PulseStream Feature Store", version="1.0", lifespan=_lifespan)


@app.get("/health")
def health() -> Any:
    try:
        _redis().ping()
    except redis.RedisError as exc:
        return JSONResponse(
            {"status": "degraded", "redis": False, "error": str(exc)}, status_code=503
        )
    return {"status": "ok", "redis": True}


@app.get("/features/device/{device_id}")
def features(device_id: str) -> dict:
    key = f"{REDIS_KEY_PREFIX}{device_id}"
    try:
        # sync redis client -> hgetall returns a plain dict (cast for mypy;
        # the async overload of redis-py is not used in this app)
        raw = cast(dict[Any, Any], _redis().hgetall(key))
    except redis.RedisError as exc:
        features_served_total.labels(result="redis_error").inc()
        raise HTTPException(status_code=503, detail=f"redis unavailable: {exc}") from exc
    if not raw:
        features_served_total.labels(result="not_found").inc()
        raise HTTPException(status_code=404, detail=f"no features for device {device_id}")
    mapping = {(k.decode() if isinstance(k, bytes) else str(k)): _coerce(v) for k, v in raw.items()}
    features_served_total.labels(result="ok").inc()
    return {"device_id": device_id, "features": mapping}
