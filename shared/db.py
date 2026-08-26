"""PostgreSQL access helpers (psycopg, sync).

Tables are created by scripts/seed_registry.py (single owner of DDL so
tests, compose init and the seed script never drift apart).

Connections are cached per-thread (one connection per thread per DSN) so
API endpoints stop paying a fresh TCP + auth round-trip per query.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg.rows import dict_row

from shared.config import Settings, get_settings

log = logging.getLogger("pulsestream.db")

_local = threading.local()


def _cached_conn(dsn: str) -> psycopg.Connection:
    """Return this thread's live connection for ``dsn``, opening one if needed."""
    cache: dict[str, psycopg.Connection] | None = getattr(_local, "conns", None)
    if cache is None:
        cache = {}
        _local.conns = cache
    conn = cache.get(dsn)
    if conn is None or conn.closed or conn.broken:
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001 - best effort on dead conns
                pass
        conn = psycopg.connect(dsn, autocommit=False)
        cache[dsn] = conn
    return conn


def _drop_cached_conn(dsn: str) -> None:
    cache: dict[str, psycopg.Connection] | None = getattr(_local, "conns", None)
    if not cache:
        return
    conn = cache.pop(dsn, None)
    if conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


@contextmanager
def connect(settings: Settings | None = None) -> Iterator[psycopg.Connection]:
    """Fresh standalone connection (for long-lived jobs / migrations)."""
    s = settings or get_settings()
    with psycopg.connect(s.postgres_dsn, autocommit=False) as conn:
        yield conn


def _run(
    sql: str,
    params: tuple | None,
    settings: Settings | None,
    *,
    write: bool,
) -> Any:
    """Execute on the pooled per-thread connection; reconnect once on failure."""
    s = settings or get_settings()
    dsn = s.postgres_dsn
    last_exc: psycopg.OperationalError | None = None
    for attempt in (1, 2):
        try:
            conn = _cached_conn(dsn)
            if write:
                with conn.cursor() as cur:
                    cur.execute(sql, params or ())
                    affected = cur.rowcount
                conn.commit()
                return affected
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(sql, params or ())
                fetched: list[dict[str, Any]] = list(cur.fetchall()) if cur.description else []
            conn.rollback()  # release locks/snapshots taken by reads
            return fetched
        except psycopg.OperationalError as exc:
            last_exc = exc
            _drop_cached_conn(dsn)
            if attempt == 2:
                raise
            log.warning("postgres connection lost; reconnecting once (%s)", exc)
    raise last_exc if last_exc else RuntimeError("unreachable")  # pragma: no cover


def query(sql: str, params: tuple | None = None, settings: Settings | None = None) -> list[dict]:
    return _run(sql, params, settings, write=False)


def execute(sql: str, params: tuple | None = None, settings: Settings | None = None) -> int:
    result: int = _run(sql, params, settings, write=True)
    return result


def executemany(
    sql: str, rows: list[tuple | dict[str, Any]], settings: Settings | None = None
) -> None:
    """Batch write through a fresh standalone connection (bulk paths only)."""
    with connect(settings) as conn, conn.cursor() as cur:
        cur.executemany(sql, rows)
        conn.commit()


# ---------------------------------------------------------------------------
# Lineage graph
# ---------------------------------------------------------------------------
def record_lineage(
    upstream: str,
    downstream: str,
    job: str,
    kind: str = "derives",
    settings: Settings | None = None,
) -> None:
    """Upsert an edge in the lineage graph.

    Nodes are free-form URIs like `kafka:raw.events`, `iceberg:silver.events`,
    `dbt:gold.device_metrics_hourly`, `api:/metrics/device/{id}`, `dashboard:overview`.
    """
    execute(
        """
        INSERT INTO lineage_edges (upstream, downstream, job, kind)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (upstream, downstream, job) DO UPDATE SET updated_at = now()
        """,
        (upstream, downstream, job, kind),
        settings,
    )


def trace_lineage(node: str, settings: Settings | None = None) -> list[dict]:
    """Recursive upstream trace of a node (returns the edge set)."""
    return query(
        """
        WITH RECURSIVE trace AS (
            SELECT upstream, downstream, job, kind, 1 AS depth
            FROM lineage_edges WHERE downstream = %s
          UNION ALL
            SELECT e.upstream, e.downstream, e.job, e.kind, t.depth + 1
            FROM lineage_edges e JOIN trace t ON e.downstream = t.upstream
            WHERE t.depth < 12
        )
        SELECT DISTINCT upstream, downstream, job, kind, depth FROM trace
        ORDER BY depth, upstream
        """,
        (node,),
        settings,
    )
