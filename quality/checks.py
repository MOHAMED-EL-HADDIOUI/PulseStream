"""Data-quality checks: definitions, evaluators and the built-in registry.

Two families of checks (see docs/DATA_CONTRACTS.md):

* Iceberg checks, executed as Trino SQL against ``iceberg.silver.*``
  (trino python client, connection built from ``settings.trino_url``):
  not-null on key columns, plausible-range violation rates, duplicate rate,
  null rates, freshness and volume.
* Kafka checks: dead-letter ratio from topic high watermarks
  (confluent_kafka AdminClient ``list_offsets``). Degrades to a warning
  result instead of failing hard when the broker or client is unavailable.

Every check returns a :class:`CheckResult`; nothing here writes to the
database -- persistence and scoring live in ``quality/run_suite.py``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from urllib.parse import urlparse

from shared.config import Topics

log = logging.getLogger("pulsestream.quality")

# -- dataset identifiers (quality_results.dataset) -------------------------
DATASET_SILVER = "iceberg:silver.enriched_events"
DATASET_KAFKA_RAW = f"kafka:{Topics.RAW_EVENTS}"

SILVER_EVENTS_TABLE = "iceberg.silver.enriched_events"

# Statuses / severities
STATUS_PASSED = "passed"
STATUS_WARNING = "warning"
STATUS_FAILED = "failed"
SEVERITY_WARNING = "warning"
SEVERITY_FAILED = "failed"

# Thresholds (contract-driven, see quality/README.md)
NULL_RATE_THRESHOLD = 0.01
DUPLICATE_RATE_THRESHOLD = 0.001
RANGE_VIOLATION_THRESHOLD = 0.001
FRESHNESS_THRESHOLD_SEC = 15 * 60  # max(event_time) within 15 min of now
VOLUME_THRESHOLD = 0.0  # rows in the last hour must be > 0 (warning only)
DLQ_RATE_THRESHOLD = 0.005

# Window scanned by the rate checks (keeps queries bounded on a growing table)
RATE_WINDOW_HOURS = 24

TEMP_RANGE = (-50.0, 150.0)
HUMIDITY_RANGE = (0.0, 100.0)

NOT_NULL_COLUMNS: tuple[str, ...] = ("event_id", "device_id", "event_time")


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single check execution."""

    status: str  # passed | warning | failed
    metric: float | None
    threshold: float | None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Check:
    """Declarative check definition.

    ``description`` is a human-readable description of the evaluator
    (the Trino SQL statement or python logic) shown in the catalog.
    ``severity`` is the status assigned when the threshold is violated
    ("warning" or "failed").
    """

    name: str
    dataset: str
    description: str
    threshold: float
    severity: str = SEVERITY_FAILED


# ---------------------------------------------------------------------------
# Execution context: shared Trino connection + Kafka coordinates
# ---------------------------------------------------------------------------
class CheckContext:
    """Resources shared by all checks in one suite run.

    Lazily opens one Trino connection (catalog ``iceberg``) and hands it to
    every SQL check; ``kafka_bootstrap`` is used by the DLQ check.
    """

    def __init__(
        self, trino_url: str, trino_user: str = "pulse", kafka_bootstrap: str = ""
    ) -> None:
        self.trino_url = trino_url
        self.trino_user = trino_user
        self.kafka_bootstrap = kafka_bootstrap
        self._conn: Any = None

    def trino_query(self, sql: str) -> list[tuple]:
        """Run a query on the iceberg catalog and return all rows."""
        if self._conn is None:
            try:
                from trino.dbapi import connect
            except ImportError as exc:  # pragma: no cover - env dependent
                raise RuntimeError(
                    "the `trino` package is not installed - run pip install -r requirements.txt"
                ) from exc
            parsed = urlparse(
                self.trino_url if "://" in self.trino_url else f"http://{self.trino_url}"
            )
            self._conn = connect(
                host=parsed.hostname or "localhost",
                port=parsed.port or 8083,
                user=self.trino_user,
                catalog="iceberg",
                http_scheme=parsed.scheme or "http",
            )
        cursor = self._conn.cursor()
        cursor.execute(sql)
        rows = cursor.fetchall()
        cursor.close()
        return rows

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001 - best effort on shutdown
                pass
            self._conn = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _status_for(
    metric: float, threshold: float, severity: str, *, above_is_bad: bool = True
) -> str:
    violated = metric > threshold if above_is_bad else metric < threshold
    return severity if violated else STATUS_PASSED


def _window_start(hours: int = RATE_WINDOW_HOURS) -> str:
    """UTC wall-clock timestamp literal (silver event_time values are UTC)."""
    cutoff = datetime.now(UTC) - timedelta(hours=hours)
    return f"TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}'"


def _safe_ratio(numerator: float, denominator: float) -> float:
    return numerator / denominator if denominator else 0.0


# ---------------------------------------------------------------------------
# Iceberg (Trino SQL) evaluators
# ---------------------------------------------------------------------------
def check_not_null(ctx: CheckContext, column: str) -> CheckResult:
    """Zero tolerance for NULLs in a key column over the recent window."""
    sql = (
        f"SELECT COUNT(*), COUNT_IF({column} IS NULL) "
        f"FROM {SILVER_EVENTS_TABLE} WHERE event_time >= {_window_start()}"
    )
    total, nulls = ctx.trino_query(sql)[0]
    rate = _safe_ratio(float(nulls), float(total))
    return CheckResult(
        status=_status_for(rate, 0.0, SEVERITY_FAILED),
        metric=rate,
        threshold=0.0,
        details={"column": column, "total": int(total), "nulls": int(nulls)},
    )


def check_null_rate(ctx: CheckContext, column: str) -> CheckResult:
    """NULL rate of a key column must stay under NULL_RATE_THRESHOLD."""
    sql = (
        f"SELECT COUNT(*), COUNT_IF({column} IS NULL) "
        f"FROM {SILVER_EVENTS_TABLE} WHERE event_time >= {_window_start()}"
    )
    total, nulls = ctx.trino_query(sql)[0]
    rate = _safe_ratio(float(nulls), float(total))
    return CheckResult(
        status=_status_for(rate, NULL_RATE_THRESHOLD, SEVERITY_FAILED),
        metric=rate,
        threshold=NULL_RATE_THRESHOLD,
        details={"column": column, "total": int(total), "nulls": int(nulls)},
    )


def check_range(ctx: CheckContext, column: str, low: float, high: float) -> CheckResult:
    """Share of non-null values outside the plausible [low, high] range."""
    sql = (
        f"SELECT COUNT(*), COUNT_IF({column} < {low} OR {column} > {high}) "
        f"FROM {SILVER_EVENTS_TABLE} "
        f"WHERE event_time >= {_window_start()} AND {column} IS NOT NULL"
    )
    total, violations = ctx.trino_query(sql)[0]
    rate = _safe_ratio(float(violations), float(total))
    return CheckResult(
        status=_status_for(rate, RANGE_VIOLATION_THRESHOLD, SEVERITY_FAILED),
        metric=rate,
        threshold=RANGE_VIOLATION_THRESHOLD,
        details={
            "column": column,
            "range": [low, high],
            "total": int(total),
            "violations": int(violations),
        },
    )


def check_duplicate_rate(ctx: CheckContext) -> CheckResult:
    """(count - distinct event_id) / count over the recent window."""
    sql = (
        f"SELECT COUNT(*), COUNT(DISTINCT event_id) "
        f"FROM {SILVER_EVENTS_TABLE} WHERE event_time >= {_window_start()}"
    )
    total, distinct = ctx.trino_query(sql)[0]
    rate = _safe_ratio(float(total) - float(distinct), float(total))
    return CheckResult(
        status=_status_for(rate, DUPLICATE_RATE_THRESHOLD, SEVERITY_FAILED),
        metric=rate,
        threshold=DUPLICATE_RATE_THRESHOLD,
        details={"total": int(total), "distinct": int(distinct)},
    )


def check_freshness(ctx: CheckContext) -> CheckResult:
    """max(event_time) must be within FRESHNESS_THRESHOLD_SEC of now (UTC)."""
    sql = f"SELECT MAX(event_time) FROM {SILVER_EVENTS_TABLE}"
    row = ctx.trino_query(sql)[0]
    max_ts = row[0] if row else None
    if max_ts is None:
        return CheckResult(
            status=STATUS_FAILED,
            metric=None,
            threshold=FRESHNESS_THRESHOLD_SEC,
            details={"error": "table is empty - no max(event_time)"},
        )
    # Trino TIMESTAMP(3) arrives as a naive datetime; silver values are UTC.
    if max_ts.tzinfo is not None:
        max_ts = max_ts.astimezone(UTC).replace(tzinfo=None)
    now_utc = datetime.now(UTC).replace(tzinfo=None)
    lag_sec = (now_utc - max_ts).total_seconds()
    return CheckResult(
        status=_status_for(lag_sec, FRESHNESS_THRESHOLD_SEC, SEVERITY_FAILED),
        metric=lag_sec,
        threshold=FRESHNESS_THRESHOLD_SEC,
        details={"max_event_time": max_ts.isoformat(), "now_utc": now_utc.isoformat()},
    )


def check_volume(ctx: CheckContext) -> CheckResult:
    """Row volume in the last hour; warning-only check."""
    sql = (
        f"SELECT COUNT(*) FROM {SILVER_EVENTS_TABLE} "
        f"WHERE event_time >= TIMESTAMP "
        f"'{(datetime.now(UTC) - timedelta(hours=1)):%Y-%m-%d %H:%M:%S}'"
    )
    count = int(ctx.trino_query(sql)[0][0])
    status = STATUS_WARNING if count <= VOLUME_THRESHOLD else STATUS_PASSED
    return CheckResult(
        status=status,
        metric=float(count),
        threshold=VOLUME_THRESHOLD,
        details={"window": "last 1 hour"},
    )


# ---------------------------------------------------------------------------
# Kafka evaluators
# ---------------------------------------------------------------------------
def _topic_high_watermark(admin: Any, topic: str) -> int:
    """Sum of latest offsets across partitions (-1/empty partitions count 0)."""
    from confluent_kafka import TopicPartition

    md = admin.list_topics(topic=topic, timeout=10)
    if topic not in md.topics:
        raise RuntimeError(f"topic {topic} does not exist")
    partitions = [TopicPartition(topic, pid, -1) for pid in sorted(md.topics[topic].partitions)]
    total = 0
    for tp in admin.list_offsets(partitions, timeout=10):
        if tp.error:
            raise RuntimeError(f"list_offsets({topic}/{tp.partition}): {tp.error}")
        if tp.offset > 0:
            total += tp.offset
    return total


def check_dlq_rate(ctx: CheckContext) -> CheckResult:
    """dead-letter.events high watermark / raw.events high watermark.

    Degrades gracefully: when Kafka (or the confluent_kafka client) is
    unavailable the check reports a *warning* instead of failing the suite.
    """
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError:
        return CheckResult(
            status=STATUS_WARNING,
            metric=None,
            threshold=DLQ_RATE_THRESHOLD,
            details={"error": "confluent_kafka not installed - check skipped"},
        )
    if not ctx.kafka_bootstrap:
        return CheckResult(
            status=STATUS_WARNING,
            metric=None,
            threshold=DLQ_RATE_THRESHOLD,
            details={"error": "no kafka bootstrap servers configured - check skipped"},
        )
    try:
        admin = AdminClient({"bootstrap.servers": ctx.kafka_bootstrap})
        raw_hwm = _topic_high_watermark(admin, Topics.RAW_EVENTS)
        dlq_hwm = _topic_high_watermark(admin, Topics.DEAD_LETTER)
    except Exception as exc:  # noqa: BLE001 - degrade, do not hard-fail
        log.warning("dlq_rate check degraded: %s", exc)
        return CheckResult(
            status=STATUS_WARNING,
            metric=None,
            threshold=DLQ_RATE_THRESHOLD,
            details={"error": f"kafka unavailable: {exc}"},
        )
    if raw_hwm == 0:
        return CheckResult(
            status=STATUS_PASSED,
            metric=0.0,
            threshold=DLQ_RATE_THRESHOLD,
            details={"raw_hwm": 0, "dlq_hwm": dlq_hwm, "note": "raw.events is empty"},
        )
    rate = dlq_hwm / raw_hwm
    return CheckResult(
        status=_status_for(rate, DLQ_RATE_THRESHOLD, SEVERITY_FAILED),
        metric=rate,
        threshold=DLQ_RATE_THRESHOLD,
        details={"raw_hwm": raw_hwm, "dlq_hwm": dlq_hwm},
    )


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------
def build_builtin_checks() -> dict[str, tuple[Check, Callable[[CheckContext], CheckResult]]]:
    """The built-in catalog: name -> (Check definition, evaluator)."""
    registry: dict[str, tuple[Check, Callable[[CheckContext], CheckResult]]] = {}

    def add(check: Check, evaluator: Callable[[CheckContext], CheckResult]) -> None:
        registry[check.name] = (check, evaluator)

    for column in NOT_NULL_COLUMNS:
        add(
            Check(
                name=f"not_null_{column}",
                dataset=DATASET_SILVER,
                description=f"Trino SQL: COUNT_IF({column} IS NULL) = 0 over last 24h",
                threshold=0.0,
                severity=SEVERITY_FAILED,
            ),
            partial(check_not_null, column=column),
        )
        add(
            Check(
                name=f"null_rate_{column}",
                dataset=DATASET_SILVER,
                description=f"Trino SQL: null share of {column} < {NULL_RATE_THRESHOLD} over last 24h",
                threshold=NULL_RATE_THRESHOLD,
                severity=SEVERITY_FAILED,
            ),
            partial(check_null_rate, column=column),
        )

    add(
        Check(
            name="temperature_in_range",
            dataset=DATASET_SILVER,
            description=(
                "Trino SQL: share of temperature values outside "
                f"[{TEMP_RANGE[0]}, {TEMP_RANGE[1]}] <= {RANGE_VIOLATION_THRESHOLD}"
            ),
            threshold=RANGE_VIOLATION_THRESHOLD,
            severity=SEVERITY_FAILED,
        ),
        lambda ctx: check_range(ctx, "temperature", *TEMP_RANGE),
    )
    add(
        Check(
            name="humidity_in_range",
            dataset=DATASET_SILVER,
            description=(
                "Trino SQL: share of humidity values outside "
                f"[{HUMIDITY_RANGE[0]}, {HUMIDITY_RANGE[1]}] <= {RANGE_VIOLATION_THRESHOLD}"
            ),
            threshold=RANGE_VIOLATION_THRESHOLD,
            severity=SEVERITY_FAILED,
        ),
        lambda ctx: check_range(ctx, "humidity", *HUMIDITY_RANGE),
    )
    add(
        Check(
            name="duplicate_rate",
            dataset=DATASET_SILVER,
            description=(
                "Trino SQL: (COUNT(*) - COUNT(DISTINCT event_id)) / COUNT(*) "
                f"<= {DUPLICATE_RATE_THRESHOLD} over last 24h"
            ),
            threshold=DUPLICATE_RATE_THRESHOLD,
            severity=SEVERITY_FAILED,
        ),
        check_duplicate_rate,
    )
    add(
        Check(
            name="freshness_max_event_time",
            dataset=DATASET_SILVER,
            description=(
                f"Trino SQL: MAX(event_time) within {FRESHNESS_THRESHOLD_SEC:.0f}s of now (UTC)"
            ),
            threshold=FRESHNESS_THRESHOLD_SEC,
            severity=SEVERITY_FAILED,
        ),
        check_freshness,
    )
    add(
        Check(
            name="volume_last_hour",
            dataset=DATASET_SILVER,
            description="Trino SQL: row count of the last hour > 0 (warning only)",
            threshold=VOLUME_THRESHOLD,
            severity=SEVERITY_WARNING,
        ),
        check_volume,
    )
    add(
        Check(
            name="dlq_rate",
            dataset=DATASET_KAFKA_RAW,
            description=(
                f"Kafka AdminClient list_offsets: hwm({Topics.DEAD_LETTER}) / "
                f"hwm({Topics.RAW_EVENTS}) <= {DLQ_RATE_THRESHOLD} "
                "(degrades to warning when Kafka is unreachable)"
            ),
            threshold=DLQ_RATE_THRESHOLD,
            severity=SEVERITY_FAILED,
        ),
        check_dlq_rate,
    )
    return registry


#: Module-level snapshot of the built-in catalog.
BUILTIN_CHECKS = build_builtin_checks()


def run_check(
    check: Check, evaluator: Callable[[CheckContext], CheckResult], ctx: CheckContext
) -> CheckResult:
    """Execute one check; evaluator exceptions become failed results."""
    try:
        result = evaluator(ctx)
        log.info(
            "check=%s dataset=%s status=%s metric=%s",
            check.name,
            check.dataset,
            result.status,
            result.metric,
        )
        return result
    except Exception as exc:  # noqa: BLE001 - one bad check must not kill the suite
        log.exception("check %s errored", check.name)
        return CheckResult(
            status=STATUS_FAILED,
            metric=None,
            threshold=check.threshold,
            details={"error": str(exc)},
        )
