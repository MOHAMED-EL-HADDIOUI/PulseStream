"""Unit tests for models.features.FeatureWindow + normalize_decision_score.

These call the REAL production API:
    FeatureWindow.add(ts_ms, temperature=, vibration=, status=)
    FeatureWindow.features() -> dict
    FeatureWindow.vector() -> list[float]
    normalize_decision_score(decision, low, high) -> float
"""

from __future__ import annotations

import pytest

pytest.importorskip("models.features", reason="models.features not installed")

from models.features import (  # noqa: E402
    FEATURE_COLUMNS,
    FIFTEEN_MINUTES_MS,
    FIVE_MINUTES_MS,
    FeatureWindow,
    normalize_decision_score,
)

MIN = 60_000


# ---------------------------------------------------------------------------
# normalize_decision_score
# ---------------------------------------------------------------------------
class TestNormalizeDecisionScore:
    def test_inverts_so_higher_is_more_anomalous(self):
        # decision_function: high = normal -> normalized score low.
        assert normalize_decision_score(1.0, 0.0, 1.0) == 0.0
        assert normalize_decision_score(0.0, 0.0, 1.0) == 1.0

    def test_midpoint_maps_to_half(self):
        assert normalize_decision_score(0.5, 0.0, 1.0) == pytest.approx(0.5)

    def test_clamped_to_unit_interval(self):
        # Outside the p1/p99 bounds the score must clamp, not extrapolate.
        assert normalize_decision_score(-5.0, -1.0, 1.0) == 1.0
        assert normalize_decision_score(5.0, -1.0, 1.0) == 0.0

    def test_degenerate_bounds_return_neutral_half(self):
        # high <= low is invalid metadata; contract says neutral 0.5.
        assert normalize_decision_score(0.3, 1.0, 1.0) == 0.5
        assert normalize_decision_score(0.3, 2.0, 1.0) == 0.5


# ---------------------------------------------------------------------------
# FeatureWindow.add / features / vector
# ---------------------------------------------------------------------------
def _add(window: FeatureWindow, ts_ms: int, **kw) -> None:
    window.add(ts_ms, **kw)


class TestFeatureWindowBasics:
    def test_add_requires_ts_ms(self):
        w = FeatureWindow()
        with pytest.raises(TypeError):
            _add(w)  # type: ignore[call-arg]

    def test_empty_features_are_zero_valued_and_numeric(self):
        feats = FeatureWindow().features()
        for col in FEATURE_COLUMNS:
            assert col in feats
            assert isinstance(feats[col], (int, float))
        assert all(feats[c] == 0 for c in FEATURE_COLUMNS)

    def test_vector_matches_feature_column_order(self):
        w = FeatureWindow()
        w.add(1_000, temperature=50.0, vibration=5.0)
        vec = w.vector()
        assert len(vec) == len(FEATURE_COLUMNS)
        feats = w.features()
        assert vec == [float(feats[c]) for c in FEATURE_COLUMNS]

    def test_last_ts_ms_tracks_newest_event(self):
        w = FeatureWindow()
        w.add(1_000, temperature=20.0)
        w.add(500, temperature=21.0)  # out-of-order arrival
        assert w.last_ts_ms == 1_000


class TestFeatureWindowAggregates:
    def test_mean_std_delta_over_window(self):
        w = FeatureWindow()
        base = 100 * MIN
        temps = [10.0, 20.0, 30.0]
        for i, t in enumerate(temps):
            w.add(base + i * MIN, temperature=t)
        f = w.features()
        assert f["temp_mean_5m"] == pytest.approx(20.0)
        assert f["temp_std_5m"] == pytest.approx(8.164965809)  # pstdev of 10/20/30
        assert f["temp_delta_5m"] == pytest.approx(20.0)  # last - first by ts order
        assert f["event_count_5m"] == 3

    def test_temp_delta_uses_timestamp_order_not_insertion_order(self):
        w = FeatureWindow()
        base = 200 * MIN
        w.add(base + 2 * MIN, temperature=30.0)  # inserted first, later in time
        w.add(base + 0 * MIN, temperature=10.0)
        assert w.features()["temp_delta_5m"] == pytest.approx(30.0 - 10.0)

    def test_vibration_mean_max(self):
        w = FeatureWindow()
        base = 300 * MIN
        for i, v in enumerate([1.0, 3.0]):
            w.add(base + i * MIN, vibration=v)
        f = w.features()
        assert f["vibration_mean_5m"] == pytest.approx(2.0)
        assert f["vibration_max_5m"] == pytest.approx(3.0)

    def test_error_count_spans_full_15m_window(self):
        w = FeatureWindow()
        base = 400 * MIN
        w.add(base, status="ok")
        w.add(base + 14 * MIN, status="error")
        w.add(base + 16 * MIN, status="error")  # outside 15m of newest event
        f = w.features()
        assert f["error_count_15m"] >= 1
        # The ok event at base is evicted (>15m behind newest).
        assert f["event_count_5m"] <= 2


class TestFeatureWindowEviction:
    def test_entries_older_than_15m_evicted(self):
        w = FeatureWindow()
        base = 500 * MIN
        w.add(base, temperature=42.0)
        w.add(base + FIFTEEN_MINUTES_MS + 1, temperature=43.0)
        assert len(w) == 1

    def test_old_events_do_not_pollute_new_windows(self):
        w = FeatureWindow()
        base = 600 * MIN
        w.add(base, temperature=100.0)
        w.add(base + FIVE_MINUTES_MS + MIN, temperature=0.0)  # old one now evicted
        f = w.features()
        assert f["temp_mean_5m"] == pytest.approx(0.0)
        assert f["temp_delta_5m"] == 0.0

    def test_replay_determinism(self):
        """Same events replayed through a fresh window give identical features."""
        events = [
            (700 * MIN + i * MIN, {"temperature": 20.0 + i, "vibration": 5.0}) for i in range(10)
        ]
        w1, w2 = FeatureWindow(), FeatureWindow()
        for ts, kw in events:
            w1.add(ts, **kw)
            w2.add(ts, **kw)
        assert w1.features() == w2.features()
