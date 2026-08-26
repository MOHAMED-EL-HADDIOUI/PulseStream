"""Data quality endpoints: dataset scores + check-run history (Postgres)."""

from __future__ import annotations

import datetime as dt
import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.deps import CurrentUser, pg_query

log = logging.getLogger("pulsestream.api.quality")
router = APIRouter(tags=["quality"])


class QualityScore(BaseModel):
    dataset: str
    score: float
    checks_total: int
    checks_passed: int
    updated_at: dt.datetime


class QualityRun(BaseModel):
    id: int
    run_id: str
    checked_at: dt.datetime
    dataset: str
    check_name: str
    status: str
    metric: float | None = None
    threshold: float | None = None
    details: dict[str, Any] | None = None


@router.get("/quality/scores", response_model=list[QualityScore])
def quality_scores(user: dict = CurrentUser) -> list[QualityScore]:
    """Current quality score per dataset (0..1)."""
    try:
        rows = pg_query(
            """
            SELECT dataset, score, checks_total, checks_passed, updated_at
            FROM quality_scores ORDER BY dataset
            """
        )
    except Exception as exc:  # noqa: BLE001
        log.error("postgres failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    return [QualityScore(**row) for row in rows]


@router.get("/quality/runs", response_model=list[QualityRun])
def quality_runs(
    dataset: str | None = Query(None, description="e.g. iceberg:silver.enriched_events"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    user: dict = CurrentUser,
) -> list[QualityRun]:
    """Check-run history, newest first."""
    try:
        if dataset is not None:
            rows = pg_query(
                """
                SELECT id, run_id, checked_at, dataset, check_name, status,
                       metric, threshold, details
                FROM quality_results
                WHERE dataset = %s
                ORDER BY checked_at DESC
                LIMIT %s OFFSET %s
                """,
                (dataset, limit, offset),
            )
        else:
            rows = pg_query(
                """
                SELECT id, run_id, checked_at, dataset, check_name, status,
                       metric, threshold, details
                FROM quality_results
                ORDER BY checked_at DESC
                LIMIT %s OFFSET %s
                """,
                (limit, offset),
            )
    except Exception as exc:  # noqa: BLE001
        log.error("postgres failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    return [QualityRun(**row) for row in rows]
