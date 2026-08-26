"""Dead-letter queue endpoints: list records (operator) + reprocess (admin)."""

from __future__ import annotations

import datetime as dt
import json
import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from api.deps import SettingsDep, pg_exec, pg_query, require_role
from shared.config import Settings
from shared.kafka_io import EventProducer
from shared.schema_registry import SchemaRegistryClient

log = logging.getLogger("pulsestream.api.dlq")
router = APIRouter(tags=["dlq"])


class DlqRecord(BaseModel):
    dlq_id: str
    source_topic: str
    original_key: str | None = None
    failure_stage: str
    failure_reason: str
    details: dict[str, Any] | None = None
    payload: dict[str, Any] | None = None
    failed_at: dt.datetime
    reprocessed_at: dt.datetime | None = None
    reprocessed_by: str | None = None
    status: str


class DlqPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[DlqRecord]


class ReprocessResult(BaseModel):
    dlq_id: str
    status: str
    source_topic: str
    reprocessed_by: str
    reprocessed_at: dt.datetime


def _row_to_record(row: dict[str, Any]) -> DlqRecord:
    details = row.get("details")
    if isinstance(details, str):
        try:
            details = json.loads(details)
        except json.JSONDecodeError:
            details = {"raw": details}
    payload_raw = row.get("payload")
    payload: dict[str, Any] | None = None
    if isinstance(payload_raw, str):
        try:
            payload = json.loads(payload_raw)
        except json.JSONDecodeError:
            payload = {"raw": payload_raw}
    status = "reprocessed" if row.get("reprocessed_at") is not None else "failed"
    return DlqRecord(
        dlq_id=row["dlq_id"],
        source_topic=row["source_topic"],
        original_key=row.get("original_key"),
        failure_stage=row["failure_stage"],
        failure_reason=row["failure_reason"],
        details=details,
        payload=payload,
        failed_at=row["failed_at"],
        reprocessed_at=row.get("reprocessed_at"),
        reprocessed_by=row.get("reprocessed_by"),
        status=status,
    )


@router.get("/dlq", response_model=DlqPage)
def list_dlq(
    stage: str | None = Query(None, description="schema | quality | enrichment | sink"),
    reason: str | None = Query(None, description="e.g. OUT_OF_RANGE, DUPLICATE_EVENT"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    user: dict = Depends(require_role("operator")),
) -> DlqPage:
    """Paginated dead-letter records from Postgres `dlq_records`."""
    clauses: list[str] = []
    params: list[Any] = []
    if stage is not None:
        clauses.append("failure_stage = %s")
        params.append(stage)
    if reason is not None:
        clauses.append("failure_reason = %s")
        params.append(reason)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    try:
        total_rows = pg_query(f"SELECT count(*) AS n FROM dlq_records {where}", tuple(params))
        rows = pg_query(
            f"""
            SELECT dlq_id, source_topic, original_key, failure_stage, failure_reason,
                   details, payload, failed_at, reprocessed_at, reprocessed_by
            FROM dlq_records {where}
            ORDER BY failed_at DESC
            LIMIT %s OFFSET %s
            """,
            tuple(params + [limit, offset]),
        )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"Postgres unavailable: {exc}") from exc
    return DlqPage(
        total=int(total_rows[0]["n"]),
        limit=limit,
        offset=offset,
        items=[_row_to_record(row) for row in rows],
    )


@router.post("/dlq/{dlq_id}/reprocess", response_model=ReprocessResult)
def reprocess_dlq(
    dlq_id: str,
    user: dict = Depends(require_role("admin")),
    settings: Settings = SettingsDep,
) -> ReprocessResult:
    """Republish the original payload to its source topic and mark reprocessed."""
    try:
        rows = pg_query(
            "SELECT dlq_id, source_topic, original_key, payload, reprocessed_at "
            "FROM dlq_records WHERE dlq_id = %s",
            (dlq_id,),
        )
    except Exception as exc:  # noqa: BLE001
        log.error("dlq reprocess lookup failed: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    if not rows:
        raise HTTPException(status_code=404, detail=f"DLQ record {dlq_id} not found")
    row = rows[0]
    if row["reprocessed_at"] is not None:
        raise HTTPException(status_code=409, detail=f"DLQ record {dlq_id} was already reprocessed")

    try:
        payload: dict[str, Any] = json.loads(row["payload"])
    except (TypeError, json.JSONDecodeError):
        raise HTTPException(status_code=422, detail="stored payload is not valid JSON") from None

    producer = EventProducer(
        settings.kafka_bootstrap,
        registry=SchemaRegistryClient(settings.schema_registry_ccompat),
        client_id="pulsestream-dlq-reprocess",
    )
    try:
        producer.send_json(row["source_topic"], payload, key=row.get("original_key"))
        producer.flush()
        if producer.errors:
            raise RuntimeError("; ".join(producer.errors))
    except Exception as exc:  # noqa: BLE001
        log.error("dlq republish failed topic=%s: %s", row["source_topic"], exc)
        raise HTTPException(
            status_code=502,
            detail=f"failed to republish to {row['source_topic']} (see server logs)",
        ) from exc

    try:
        pg_exec(
            """
            UPDATE dlq_records SET reprocessed_at = now(), reprocessed_by = %s
            WHERE dlq_id = %s
            """,
            (user["username"], dlq_id),
        )
        updated = pg_query("SELECT reprocessed_at FROM dlq_records WHERE dlq_id = %s", (dlq_id,))
    except Exception as exc:  # noqa: BLE001
        log.error("dlq status update failed after republish dlq_id=%s: %s", dlq_id, exc)
        raise HTTPException(
            status_code=503,
            detail="republished to Kafka but failed to record status (see server logs)",
        ) from exc

    return ReprocessResult(
        dlq_id=dlq_id,
        status="reprocessed",
        source_topic=row["source_topic"],
        reprocessed_by=user["username"],
        reprocessed_at=updated[0]["reprocessed_at"],
    )
