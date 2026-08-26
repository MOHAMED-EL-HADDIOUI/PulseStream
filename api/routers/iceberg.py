"""Iceberg endpoints via Trino: snapshot list + guarded read-only passthrough."""

from __future__ import annotations

import logging
import re
from typing import Any, cast

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from api.deps import (
    CurrentUser,
    SettingsDep,
    assert_read_only_sql,
    require_role,
    strip_sql_comments,
    trino_query,
)
from shared.config import Settings

log = logging.getLogger("pulsestream.api.iceberg")
router = APIRouter(tags=["iceberg"])

TABLE_PATTERN = re.compile(r"^[a-z_]+\.[a-z_]+$")
_LIMIT_PATTERN = re.compile(r"\bLIMIT\s+(\d+)\b", re.IGNORECASE)
# String-literal masking so LIMIT detection never matches text inside quotes
# (e.g. WHERE name = 'LIMIT 999999') and clamping never corrupts literals.
_STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")
SNAPSHOT_LIMIT = 50
MAX_QUERY_LIMIT = 1000


def _enforce_limit(statement: str, max_rows: int) -> str:
    """Append/clamp a row cap, operating only outside string literals."""
    maskable = _STRING_LITERAL.sub("''", statement)
    match = _LIMIT_PATTERN.search(maskable)
    if match is None:
        return f"{statement} LIMIT {max_rows}"
    requested = int(match.group(1))
    if requested <= max_rows:
        return statement
    # Replace the first outer-statement LIMIT; literals were masked for the
    # search, but the substitution runs on the original via a span.
    span = match.span(0)
    return statement[: span[0]] + f"LIMIT {max_rows}" + statement[span[1] :]


class IcebergSnapshot(BaseModel):
    snapshot_id: int | str
    committed_at: Any
    operation: str | None = None


class SnapshotResponse(BaseModel):
    table: str
    snapshots: list[IcebergSnapshot]


class QueryResponse(BaseModel):
    sql: str
    row_count: int
    columns: list[str]
    rows: list[dict[str, Any]]


def _validate_table(table: str) -> str:
    if not TABLE_PATTERN.match(table):
        raise HTTPException(
            status_code=422,
            detail="table must match <schema>.<name> with lowercase letters and underscores",
        )
    return table


@router.get("/iceberg/snapshots", response_model=SnapshotResponse)
def iceberg_snapshots(
    table: str = Query(
        "silver.enriched_events", description="<schema>.<table> in the iceberg catalog"
    ),
    user: dict = CurrentUser,
    settings: Settings = SettingsDep,
) -> SnapshotResponse:
    """Last 50 snapshots of an Iceberg table via Trino metadata table."""
    table = _validate_table(table)
    sql = (
        f"SELECT snapshot_id, committed_at, operation FROM {table}.snapshots "
        f"ORDER BY committed_at DESC LIMIT {SNAPSHOT_LIMIT}"
    )
    try:
        rows = trino_query(sql, settings)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        log.error("trino failure: %s", exc)
        raise HTTPException(status_code=503, detail="Trino query failed (see server logs)") from exc
    snapshots = [
        IcebergSnapshot(
            snapshot_id=cast(Any, row.get("snapshot_id")),
            committed_at=row.get("committed_at"),
            operation=row.get("operation"),
        )
        for row in rows
    ]
    return SnapshotResponse(table=table, snapshots=snapshots)


@router.get("/iceberg/query", response_model=QueryResponse)
def iceberg_query(
    sql: str = Query(..., description="read-only SQL (SELECT/WITH/SHOW/DESCRIBE)"),
    table: str | None = Query(
        None, description="optional passthrough table hint (unused in SQL rewrite)"
    ),
    user: dict = Depends(require_role("operator")),
    settings: Settings = SettingsDep,
) -> QueryResponse:
    """Run a read-only statement through Trino with LIMIT 1000 enforced."""
    if table is not None:
        table = _validate_table(table)
    checked = assert_read_only_sql(sql)
    checked = _enforce_limit(checked, MAX_QUERY_LIMIT)

    try:
        rows = trino_query(checked, settings)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        log.error("trino failure: %s", exc)
        raise HTTPException(status_code=503, detail="Trino query failed (see server logs)") from exc
    columns = list(rows[0].keys()) if rows else []
    return QueryResponse(
        sql=strip_sql_comments(sql), row_count=len(rows), columns=columns, rows=rows
    )
