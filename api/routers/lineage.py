"""Lineage endpoints: recursive upstream trace + full edge list."""

from __future__ import annotations

import logging
import re
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.deps import CurrentUser, pg_query
from shared.db import trace_lineage

log = logging.getLogger("pulsestream.api.lineage")
router = APIRouter(tags=["lineage"])

# node URIs look like kafka:raw.events, dbt:gold.daily_revenue, dashboard:overview
_NODE_PATTERN = re.compile(r"^[A-Za-z0-9_.:\-/{}]+$")

DEFAULT_NODE = "dbt:gold.daily_revenue"


class LineageNode(BaseModel):
    id: str
    label: str
    kind: str


class LineageEdge(BaseModel):
    source: str
    target: str
    job: str
    kind: str


class LineageGraph(BaseModel):
    root: str
    nodes: list[LineageNode]
    edges: list[LineageEdge]


def _node_kind(node_id: str) -> str:
    return node_id.split(":", 1)[0] if ":" in node_id else "unknown"


def _build_graph(root: str, edge_rows: list[dict[str, Any]]) -> LineageGraph:
    seen: set[str] = {root}
    nodes: list[LineageNode] = []
    edges: list[LineageEdge] = []
    seen_edges: set[tuple[str, str, str]] = set()
    for row in edge_rows:
        up, down, job, kind = row["upstream"], row["downstream"], row["job"], row["kind"]
        for node_id in (up, down):
            if node_id not in seen:
                seen.add(node_id)
                nodes.append(
                    LineageNode(
                        id=node_id,
                        label=node_id.split(":", 1)[-1],
                        kind=_node_kind(node_id),
                    )
                )
        if (up, down, job) not in seen_edges:
            seen_edges.add((up, down, job))
            edges.append(LineageEdge(source=up, target=down, job=job, kind=kind))
    return LineageGraph(root=root, nodes=nodes, edges=edges)


@router.get("/lineage/trace", response_model=LineageGraph)
def lineage_trace(
    node: str = Query(DEFAULT_NODE, description="node URI, e.g. dbt:gold.daily_revenue"),
    user: dict = CurrentUser,
) -> LineageGraph:
    """Recursive upstream trace of a node as nodes + edges for graph rendering."""
    if not _NODE_PATTERN.match(node):
        raise HTTPException(status_code=422, detail="invalid lineage node URI")
    try:
        rows = trace_lineage(node)
    except Exception as exc:  # noqa: BLE001
        log.error("postgres failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    return _build_graph(node, rows)


@router.get("/lineage/graph", response_model=LineageGraph)
def lineage_graph(
    limit: int = Query(500, ge=1, le=2000, description="max edges returned"),
    offset: int = Query(0, ge=0),
    user: dict = CurrentUser,
) -> LineageGraph:
    """Lineage edge list (paged -- the full graph can grow unbounded)."""
    try:
        rows = pg_query(
            "SELECT upstream, downstream, job, kind FROM lineage_edges "
            "ORDER BY upstream LIMIT %s OFFSET %s",
            (limit, offset),
        )
    except Exception as exc:  # noqa: BLE001
        log.error("postgres failure: %s", exc)
        raise HTTPException(
            status_code=503, detail="Postgres unavailable (see server logs)"
        ) from exc
    return _build_graph("", rows)
