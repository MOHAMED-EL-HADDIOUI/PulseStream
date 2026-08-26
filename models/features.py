"""Per-device sliding-window feature computation (pure Python, no I/O).

Implements the exact feature set from docs/DATA_CONTRACTS.md section 8:

    temp_mean_5m       rolling mean temperature, 5 min window
    temp_std_5m        rolling population std dev, 5 min window
    temp_delta_5m      last - first temperature in the 5 min window
    vibration_mean_5m  rolling mean vibration, 5 min window
    vibration_max_5m   rolling max vibration, 5 min window
    error_count_15m    device_status=error events in the last 15 min
    event_count_5m     events in the 5 min window
    updated_at         freshness marker (epoch ms of newest event seen)

The window is event-time driven: eviction is relative to the newest event
timestamp ever added, which makes replays (models/backtest.py) deterministic
and keeps the class free of wall-clock dependencies so it is trivially
unit-testable.
"""

from __future__ import annotations

from collections import deque
from statistics import pstdev
from typing import Any

FIVE_MINUTES_MS = 5 * 60 * 1000
FIFTEEN_MINUTES_MS = 15 * 60 * 1000

#: Model input columns, in fixed order (also stored in feature_metadata.json).
FEATURE_COLUMNS: tuple[str, ...] = (
    "temp_mean_5m",
    "temp_std_5m",
    "temp_delta_5m",
    "vibration_mean_5m",
    "vibration_max_5m",
    "error_count_15m",
    "event_count_5m",
)

#: Full Redis hash field list (contract section 8), features + freshness marker.
ALL_FIELDS: tuple[str, ...] = FEATURE_COLUMNS + ("updated_at",)

# (ts_ms, temperature, vibration, status)
Entry = tuple[int, float | None, float | None, str | None]


def normalize_decision_score(decision: float, low: float, high: float) -> float:
    """Min-max-normalize an IsolationForest decision_function value to 0..1.

    `decision_function` is high for normal points and low for anomalies, so
    the normalized score is inverted: 1.0 = most anomalous, 0.0 = most normal.
    `low`/`high` are typically the p1/p99 of the training distribution
    (stored in feature_metadata.json as score_bounds).
    """
    if high <= low:
        return 0.5
    score = (high - decision) / (high - low)
    return max(0.0, min(1.0, score))


class FeatureWindow:
    """Sliding windows over one device's event stream.

    Keeps up to 15 minutes of history (the longest window needed) in a
    deque of (ts_ms, temperature, vibration, status) entries. The 5-minute
    features are computed over the recent slice; error_count_15m over the
    full retained history.
    """

    def __init__(
        self,
        window_ms: int = FIVE_MINUTES_MS,
        error_window_ms: int = FIFTEEN_MINUTES_MS,
    ) -> None:
        self.window_ms = window_ms
        self.error_window_ms = error_window_ms
        self._entries: deque[Entry] = deque()
        self._max_ts = 0

    # -- mutation ----------------------------------------------------------
    def add(
        self,
        ts_ms: int,
        temperature: float | None = None,
        vibration: float | None = None,
        status: str | None = None,
    ) -> None:
        """Append one event and evict entries older than the 15 min window.

        Out-of-order arrivals are tolerated: eviction and window slicing are
        based on the newest timestamp seen, and order-sensitive features
        (temp_delta_5m) scan by timestamp rather than insertion order.
        """
        ts = int(ts_ms)
        self._entries.append((ts, temperature, vibration, status))
        if ts > self._max_ts:
            self._max_ts = ts
        self._evict()

    def _evict(self) -> None:
        cutoff = self._max_ts - self.error_window_ms
        entries = self._entries
        while entries and entries[0][0] < cutoff:
            entries.popleft()

    def _recent(self, window_ms: int) -> list[Entry]:
        cutoff = self._max_ts - window_ms
        return [e for e in self._entries if e[0] >= cutoff]

    # -- queries -----------------------------------------------------------
    def __len__(self) -> int:
        return len(self._entries)

    @property
    def last_ts_ms(self) -> int:
        """Newest event timestamp seen (epoch ms), 0 if empty."""
        return self._max_ts

    def features(self) -> dict[str, Any]:
        """Compute the contract section 8 feature set.

        Returns floats/ints with 0.0 defaults when a window has no matching
        readings, so the vector is always numeric and model-ready.
        """
        recent = self._recent(self.window_ms)
        temps = sorted((ts, t) for ts, t, _, _ in recent if t is not None)
        temp_values = [t for _, t in temps]
        vibs = [v for _, _, v, _ in recent if v is not None]

        temp_mean = sum(temp_values) / len(temp_values) if temp_values else 0.0
        temp_std = pstdev(temp_values) if temp_values else 0.0
        temp_delta = (temps[-1][1] - temps[0][1]) if temps else 0.0
        vib_mean = sum(vibs) / len(vibs) if vibs else 0.0
        vib_max = max(vibs) if vibs else 0.0
        error_count = sum(1 for _, _, _, status in self._entries if status == "error")

        return {
            "temp_mean_5m": float(temp_mean),
            "temp_std_5m": float(temp_std),
            "temp_delta_5m": float(temp_delta),
            "vibration_mean_5m": float(vib_mean),
            "vibration_max_5m": float(vib_max),
            "error_count_15m": int(error_count),
            "event_count_5m": int(len(recent)),
            "updated_at": int(self._max_ts),
        }

    def vector(self) -> list[float]:
        """Feature values ordered by FEATURE_COLUMNS (model input)."""
        feats = self.features()
        return [float(feats[column]) for column in FEATURE_COLUMNS]
