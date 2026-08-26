"""API routers -- one APIRouter per domain (see docs/DATA_CONTRACTS.md section 9)."""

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

__all__ = [
    "anomalies",
    "auth",
    "dlq",
    "iceberg",
    "lineage",
    "metrics",
    "overview",
    "quality",
    "ws",
]
