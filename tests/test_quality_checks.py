"""Unit tests for quality.checks classification logic (real production API).

Covers _status_for, _safe_ratio, CheckResult semantics and the SQL evaluators
driven through a scripted fake CheckContext (no Trino/Kafka needed).
"""

from __future__ import annotations

import pytest

pytest.importorskip("quality.checks", reason="quality.checks not installed")

from quality import checks  # noqa: E402
from quality.checks import (  # noqa: E402
    STATUS_FAILED,
    STATUS_PASSED,
    STATUS_WARNING,
    CheckContext,
    CheckResult,
    _safe_ratio,
    _status_for,
)


# ---------------------------------------------------------------------------
# _status_for: single threshold + severity model (the real spec)
# ---------------------------------------------------------------------------
class TestStatusFor:
    def test_violation_when_metric_above_threshold_returns_severity(self):
        assert _status_for(0.05, 0.01, "failed") == "failed"
        assert _status_for(0.05, 0.01, "warning") == "warning"

    def test_below_threshold_passes(self):
        assert _status_for(0.001, 0.01, "failed") == STATUS_PASSED

    def test_boundary_is_strictly_greater(self):
        # metric == threshold is NOT a violation (documented behaviour).
        assert _status_for(0.01, 0.01, "failed") == STATUS_PASSED

    def test_below_is_bad_mode_inverts_comparison(self):
        assert _status_for(5.0, 10.0, "failed", above_is_bad=False) == "failed"
        assert _status_for(15.0, 10.0, "failed", above_is_bad=False) == STATUS_PASSED


class TestSafeRatio:
    def test_zero_denominator_yields_zero(self):
        assert _safe_ratio(3, 0) == 0.0

    def test_normal_division(self):
        assert _safe_ratio(1, 4) == pytest.approx(0.25)


# ---------------------------------------------------------------------------
# CheckResult shape (guards against accidental contract drift)
# ---------------------------------------------------------------------------
def test_check_result_defaults_and_status_values():
    r = CheckResult(status=STATUS_PASSED, metric=0.1, threshold=0.01)
    assert r.details == {}
    assert r.status in (STATUS_PASSED, STATUS_WARNING, STATUS_FAILED)


# ---------------------------------------------------------------------------
# SQL evaluators via a scripted fake context
# ---------------------------------------------------------------------------
class FakeContext(CheckContext):
    """CheckContext whose trino_query returns canned rows instead of Trino.

    Rows are normalized to tuples to match the real Trino cursor shape.
    """

    def __init__(self, results: list[list[tuple]] | None = None, error: Exception | None = None):
        super().__init__(trino_url="http://localhost:8083")
        self._results = [[tuple(row) for row in result] for result in (results or [])]
        self._error = error
        self.queries: list[str] = []

    def trino_query(self, sql: str):  # type: ignore[override]
        self.queries.append(sql)
        if self._error is not None:
            raise self._error
        return self._results.pop(0)


class TestNotNullCheck:
    def test_nulls_fail_at_any_rate(self):
        ctx = FakeContext([[(100, 1)]])  # total=100, nulls=1 -> rate 0.01 > 0.0
        result = checks.check_not_null(ctx, "event_id")
        assert result.status == STATUS_FAILED
        assert result.metric == pytest.approx(0.01)
        assert result.details["column"] == "event_id"

    def test_no_nulls_pass(self):
        ctx = FakeContext([[(100, 0)]])
        assert checks.check_not_null(ctx, "device_id").status == STATUS_PASSED

    def test_sql_scans_silver_table_with_column(self):
        ctx = FakeContext([[(10, 0)]])
        checks.check_not_null(ctx, "event_time")
        assert "iceberg.silver.enriched_events" in ctx.queries[0]
        assert "COUNT_IF(event_time IS NULL)" in ctx.queries[0]


class TestRangeCheck:
    def test_violation_rate_above_threshold_fails(self):
        ctx = FakeContext([[(1000, 5)]])  # 5/1000 = 0.005 > 0.001
        result = checks.check_range(ctx, "temperature", -50.0, 150.0)
        assert result.status == STATUS_FAILED
        assert result.details["violations"] == 5

    def test_within_threshold_passes(self):
        ctx = FakeContext([[(1000, 0)]])
        assert checks.check_range(ctx, "temperature", -50.0, 150.0).status == STATUS_PASSED


class TestDuplicateRateCheck:
    def test_duplicates_computed_from_count_minus_distinct(self):
        ctx = FakeContext([[(100, 98)]])  # (100-98)/100 = 0.02 > 0.001
        result = checks.check_duplicate_rate(ctx)
        assert result.status == STATUS_FAILED
        assert result.metric == pytest.approx(0.02)

    def test_empty_table_does_not_crash(self):
        ctx = FakeContext([[(0, 0)]])  # safe_ratio handles the zero denominator
        result = checks.check_duplicate_rate(ctx)
        assert result.metric == 0.0
        assert result.status == STATUS_PASSED


class TestFreshnessCheck:
    def _ctx_with_max(self, max_event_time):
        return FakeContext([[(max_event_time,)]])

    def test_stale_table_fails(self):
        from datetime import UTC, datetime, timedelta

        stale = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=6)
        result = checks.check_freshness(self._ctx_with_max(stale))
        assert result.status == STATUS_FAILED
        assert result.metric is not None and result.metric > checks.FRESHNESS_THRESHOLD_SEC

    def test_fresh_table_passes(self):
        from datetime import UTC, datetime, timedelta

        fresh = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
        result = checks.check_freshness(self._ctx_with_max(fresh))
        assert result.status == STATUS_PASSED

    def test_aware_datetime_input_normalized_to_naive_utc(self):
        from datetime import UTC, datetime, timedelta

        aware = datetime.now(UTC) - timedelta(minutes=1)  # tz-aware on purpose
        result = checks.check_freshness(self._ctx_with_max(aware))
        assert result.status == STATUS_PASSED

    def test_empty_table_reports_failed_with_details(self):
        result = checks.check_freshness(FakeContext([[(None,)]]))
        assert result.status == STATUS_FAILED
        assert "empty" in result.details.get("error", "")


class TestDlqRateCheckDegradation:
    def test_missing_kafka_config_degrades_to_warning_not_failure(self):
        ctx = CheckContext(trino_url="http://localhost:8083", kafka_bootstrap="")
        result = checks.check_dlq_rate(ctx)
        assert result.status == STATUS_WARNING
