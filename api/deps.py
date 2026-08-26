"""Shared FastAPI dependencies: auth, Postgres, ClickHouse, Redis, Trino.

Everything is wired from `shared.config.Settings` (env-var driven, see
.env.example). Synchronous clients are used throughout; FastAPI runs sync
endpoints in its threadpool so nothing blocks the event loop here.
"""

from __future__ import annotations

import logging
import re
from typing import Any

import jwt
import redis
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer

from shared import db as pg
from shared.config import Settings, get_settings
from shared.security import decode_token

log = logging.getLogger("pulsestream.api.deps")

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
_settings_cache: Settings | None = None


def get_app_settings() -> Settings:
    """Cached settings accessor (FastAPI dependency)."""
    global _settings_cache
    if _settings_cache is None:
        _settings_cache = get_settings()
    return _settings_cache


SettingsDep = Depends(get_app_settings)


# ---------------------------------------------------------------------------
# Auth: OAuth2 password bearer + JWT + role hierarchy
# ---------------------------------------------------------------------------
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token", auto_error=False)

ROLE_RANK: dict[str, int] = {"viewer": 1, "operator": 2, "admin": 3}


def get_current_user(
    credentials: str | None = Depends(oauth2_scheme),
    settings: Settings = SettingsDep,
) -> dict[str, Any]:
    """Validate the bearer JWT. Raises 401 on missing/invalid/expired token."""
    if not credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )
    try:
        payload = decode_token(credentials, settings.api_jwt_secret)
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token has expired",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc
    except jwt.PyJWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc
    role = payload.get("role")
    if role not in ROLE_RANK:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Token carries an unknown role",
        )
    return {"username": payload.get("sub", ""), "role": role}


CurrentUser = Depends(get_current_user)


def require_role(min_role: str) -> Any:
    """Role guard dependency. Hierarchy: admin > operator > viewer.

    Usage: `Depends(require_role("operator"))` inside a route signature.
    """
    if min_role not in ROLE_RANK:
        raise ValueError(f"unknown role {min_role!r}")
    needed = ROLE_RANK[min_role]

    def guard(user: dict[str, Any] = CurrentUser) -> dict[str, Any]:
        if ROLE_RANK.get(user["role"], 0) < needed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"This operation requires the '{min_role}' role or higher",
            )
        return user

    return guard


# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
def pg_query(sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
    """Run a read query through shared.db (own connection, dict rows)."""
    return pg.query(sql, params)


def pg_exec(sql: str, params: tuple[Any, ...] | None = None) -> int:
    """Run a write through shared.db; returns affected row count."""
    return pg.execute(sql, params)


# ---------------------------------------------------------------------------
# ClickHouse
# ---------------------------------------------------------------------------
_ch_client: Any = None


def get_ch_client(settings: Settings = SettingsDep) -> Any:
    """Cached clickhouse-connect client over HTTP (port 8123)."""
    global _ch_client
    if _ch_client is None:
        import clickhouse_connect

        _ch_client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_db,
        )
    return _ch_client


ChClient = Depends(get_ch_client)


# ---------------------------------------------------------------------------
# Redis
# ---------------------------------------------------------------------------
_redis_client: redis.Redis | None = None


def get_redis_client(settings: Settings = SettingsDep) -> redis.Redis:
    """Cached Redis client (decode_responses on: JSON strings everywhere)."""
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    return _redis_client


RedisClient = Depends(get_redis_client)


# ---------------------------------------------------------------------------
# Trino (read-only guard)
# ---------------------------------------------------------------------------
_TRINO_CATALOG = "iceberg"
# NOTE: EXPLAIN is deliberately NOT allowed - `EXPLAIN ANALYZE` executes its
# inner statement in Trino and can therefore perform writes.
_ALLOWED_STATEMENT_PREFIXES = ("SELECT", "WITH", "SHOW", "DESCRIBE")
_LINE_COMMENT = re.compile(r"--[^\n]*")
_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)


def strip_sql_comments(sql: str) -> str:
    """Remove -- line comments and /* */ block comments from a statement."""
    return _BLOCK_COMMENT.sub(" ", _LINE_COMMENT.sub(" ", sql)).strip()


def assert_read_only_sql(sql: str) -> str:
    """Guard Trino passthrough: only read-only statements are accepted.

    Rules: strip comments, reject empty input, reject stacked statements,
    require the first keyword to be SELECT/WITH/SHOW/DESCRIBE (EXPLAIN is
    rejected because `EXPLAIN ANALYZE` executes its statement). Comments
    cannot smuggle a different first keyword: they are stripped first.
    Anything else -> HTTP 403. Returns the stripped statement.
    """
    stripped = strip_sql_comments(sql)
    if not stripped:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Empty SQL statement")
    statements = [part.strip() for part in stripped.split(";") if part.strip()]
    if len(statements) > 1:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Multiple statements are not allowed; send one read-only query",
        )
    if not statements:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Empty SQL statement")
    statement = statements[0]
    head = statement.upper()
    if not head.startswith(_ALLOWED_STATEMENT_PREFIXES):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=("Only read-only statements are allowed (SELECT, WITH, SHOW, DESCRIBE)"),
        )
    return statement


def trino_query(
    sql: str, settings: Settings | None = None, user: str | None = None
) -> list[dict[str, Any]]:
    """Run a guarded read-only statement on Trino and return dict rows.

    Raises HTTPException(403) for anything that is not read-only.
    """
    statement = assert_read_only_sql(sql)
    s = settings or get_app_settings()
    from trino.dbapi import connect as trino_connect

    host_port = s.trino_url.split("://", 1)[-1].rstrip("/")
    host, _, port = host_port.partition(":")
    conn = trino_connect(
        host=host,
        port=int(port or 8080),
        user=user or s.trino_user,
        catalog=_TRINO_CATALOG,
    )
    try:
        cur = conn.cursor()
        cur.execute(statement)
        columns = [d[0] for d in cur.description or []]
        return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]
    finally:
        conn.close()


def get_request_route(request: Request) -> str:
    """Best-effort route template for metrics labels (avoids cardinality blowup).

    Unmatched routes (404 scans, probes) collapse to a fixed label instead of
    emitting one label series per raw path.
    """
    route = request.scope.get("route")
    template = getattr(route, "path", None)
    if template:
        return template
    return "unmatched"


# ---------------------------------------------------------------------------
# Login rate limiting (brute-force protection, in-memory sliding window)
# ---------------------------------------------------------------------------
class LoginRateLimiter:
    """Sliding-window limiter per client host for POST /auth/token."""

    def __init__(self, max_attempts: int = 5, window_seconds: float = 60.0) -> None:
        self.max_attempts = max_attempts
        self.window = window_seconds
        self._attempts: dict[str, list[float]] = {}

    def check(self, request: Request) -> None:
        import time as _time

        client_ip = request.client.host if request.client else "unknown"
        now = _time.monotonic()
        recent = [t for t in self._attempts.get(client_ip, []) if now - t < self.window]
        if len(recent) >= self.max_attempts:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Too many login attempts; try again shortly",
            )
        recent.append(now)
        self._attempts[client_ip] = recent


login_rate_limit = LoginRateLimiter().check
