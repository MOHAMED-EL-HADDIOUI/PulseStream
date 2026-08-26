"""PulseStream realtime API -- FastAPI application factory (port 8002).

Run:  uvicorn api.main:app --host 0.0.0.0 --port 8002
Docs: /docs (OpenAPI). Auth: POST /auth/token (OAuth2 password flow).
Prometheus metrics on :9102/metrics via shared.metrics.
"""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from api.deps import get_app_settings, get_request_route
from api.routers import (
    anomalies,
    auth,
    dlq,
    iceberg,
    lineage,
    metrics,
    overview,
    quality,
    ws,
)
from shared.config import Settings
from shared.metrics import Counter, Histogram, start_http_server
from shared.security import ensure_production_secret

log = logging.getLogger("pulsestream.api.main")

API_METRICS_PORT = 9102
CORS_ORIGINS = ["http://localhost:3000", "http://localhost:5173"]

REQUESTS_TOTAL = Counter(
    "pulse_api_requests_total", "HTTP requests served by the API", ("route", "status")
)
REQUEST_LATENCY = Histogram(
    "pulse_api_latency_seconds", "HTTP request latency in seconds", ("route",)
)


class SlidingWindowRateLimiter:
    """In-memory per-client sliding window (single-process deployments)."""

    def __init__(self, max_per_minute: int | None = None) -> None:
        import os

        raw = os.getenv("API_RATE_LIMIT_PER_MIN")
        self.max = int(raw) if raw else (max_per_minute or 300)
        self._hits: dict[str, list[float]] = {}

    def check(self, client_ip: str) -> bool:
        """True when the request is allowed; records the hit otherwise False."""
        now = time.monotonic()
        recent = [t for t in self._hits.get(client_ip, []) if now - t < 60.0]
        if len(recent) >= self.max:
            self._hits[client_ip] = recent
            return False
        recent.append(now)
        self._hits[client_ip] = recent
        return True


_rate_limiter = SlidingWindowRateLimiter()


class ComponentHealth(BaseModel):
    ok: bool
    detail: str | None = None


class HealthResponse(BaseModel):
    status: str
    components: dict[str, ComponentHealth]


def _sanitize(exc: Exception) -> str:
    """Exception type name only -- never leak driver/host/SQL internals."""
    return type(exc).__name__


def _check_kafka(settings: Settings) -> ComponentHealth:
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        metadata = admin.list_topics(timeout=5)
        return ComponentHealth(ok=True, detail=f"{len(metadata.topics)} topics")
    except Exception as exc:  # noqa: BLE001
        log.warning("health check kafka failed: %s", exc)
        return ComponentHealth(ok=False, detail=_sanitize(exc))


def _check_postgres(settings: Settings) -> ComponentHealth:
    try:
        import psycopg

        with psycopg.connect(settings.postgres_dsn, connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return ComponentHealth(ok=True)
    except Exception as exc:  # noqa: BLE001
        log.warning("health check postgres failed: %s", exc)
        return ComponentHealth(ok=False, detail=_sanitize(exc))


def _check_clickhouse(settings: Settings) -> ComponentHealth:
    try:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
        )
        ok = bool(client.ping())
        client.close()
        return ComponentHealth(ok=ok)
    except Exception as exc:  # noqa: BLE001
        log.warning("health check clickhouse failed: %s", exc)
        return ComponentHealth(ok=False, detail=_sanitize(exc))


def _check_redis(settings: Settings) -> ComponentHealth:
    try:
        import redis

        client = redis.Redis.from_url(settings.redis_url, socket_connect_timeout=3)
        ok = bool(client.ping())
        client.close()
        return ComponentHealth(ok=ok)
    except Exception as exc:  # noqa: BLE001
        log.warning("health check redis failed: %s", exc)
        return ComponentHealth(ok=False, detail=_sanitize(exc))


def create_app() -> FastAPI:
    settings = get_app_settings()
    ensure_production_secret(settings.api_jwt_secret)
    app = FastAPI(
        title="PulseStream API",
        version="1.0.0",
        description="Realtime API + sink service for the PulseStream platform",
    )

    # OTel tracing (no-op unless OTEL_EXPORTER_OTLP_ENDPOINT is set + SDK present).
    from shared.telemetry import instrument_fastapi

    instrument_fastapi(app, service_name="pulsestream-api")

    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next: Any) -> Any:
        request_id = uuid.uuid4().hex[:12]
        request.state.request_id = request_id
        start = time.perf_counter()

        # Global per-IP rate limit (defense in depth on top of the login
        # limiter; health probes are exempt so orchestrator checks never 429).
        if request.url.path != "/health":
            client_ip = request.client.host if request.client else "unknown"
            if not _rate_limiter.check(client_ip):
                REQUESTS_TOTAL.labels(route=get_request_route(request), status="429").inc()
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Rate limit exceeded", "request_id": request_id},
                )

        response = await call_next(request)
        elapsed = time.perf_counter() - start
        route = get_request_route(request)
        REQUESTS_TOTAL.labels(route=route, status=str(response.status_code)).inc()
        REQUEST_LATENCY.labels(route=route).observe(elapsed)
        response.headers["X-Request-ID"] = request_id
        return response

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        request_id = getattr(getattr(request, "state", None), "request_id", None) or "-"
        log.exception("unhandled exception request_id=%s: %s", request_id, exc)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error", "request_id": request_id},
        )

    _health_cache: dict[str, Any] = {"at": 0.0, "payload": None}
    HEALTH_CACHE_SECONDS = 5.0

    @app.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        # Cached briefly so orchestrator probes / scrapes cannot turn this
        # endpoint into a serial 4-connection-per-request DoS vector.
        now = time.monotonic()
        cached = _health_cache["payload"]
        if cached is not None and now - _health_cache["at"] < HEALTH_CACHE_SECONDS:
            return cached
        components = {
            "kafka": _check_kafka(settings),
            "postgres": _check_postgres(settings),
            "clickhouse": _check_clickhouse(settings),
            "redis": _check_redis(settings),
        }
        overall = "ok" if all(c.ok for c in components.values()) else "degraded"
        payload = HealthResponse(status=overall, components=components)
        _health_cache["at"] = now
        _health_cache["payload"] = payload
        return payload

    app.include_router(auth.router, prefix="/auth")
    app.include_router(overview.router, prefix="/v1")
    app.include_router(metrics.router, prefix="/v1")
    app.include_router(anomalies.router, prefix="/v1")
    app.include_router(dlq.router, prefix="/v1")
    app.include_router(quality.router, prefix="/v1")
    app.include_router(lineage.router, prefix="/v1")
    app.include_router(iceberg.router, prefix="/v1")
    app.include_router(ws.router, prefix="/v1")

    @app.on_event("startup")
    def _on_startup() -> None:
        try:
            start_http_server(API_METRICS_PORT)
            log.info("prometheus metrics on :%d/metrics", API_METRICS_PORT)
        except OSError as exc:
            log.warning("metrics server not started: %s", exc)
        # Best effort: record that the API serves the dashboard.
        try:
            from shared.db import record_lineage

            record_lineage("api:/v1/overview", "dashboard:overview", job="api", kind="serves")
        except Exception as exc:  # noqa: BLE001
            log.info("lineage self-registration skipped: %s", exc)

    return app


app = create_app()
