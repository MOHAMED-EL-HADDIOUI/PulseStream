"""Historical backtest of the trained anomaly detector.

Walks ``iceberg.silver.enriched_events`` day by day via Trino, replays the
events (ordered by event_time) through the same per-device FeatureWindow
used online, scores each bucketed feature vector with the saved
IsolationForest and counts normalized scores above ML_ANOMALY_THRESHOLD.

The report compares raised alerts with the Postgres ``anomaly_incidents``
table (a precision-ish proxy: of the alerts we would have raised, how many
coincide with recorded incidents on the same day/device, and incident
recall). The JSON report is written to ``models/artifacts/backtest_report.json``.

Usage:
    python -m models.backtest               # last 7 days
    python -m models.backtest --days 3
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from urllib.parse import urlparse

from models.features import FEATURE_COLUMNS, FeatureWindow, normalize_decision_score
from models.scoring_service import METADATA_PATH, MODEL_PATH
from shared import db
from shared.config import get_settings

log = logging.getLogger("pulsestream.models.backtest")

REPORT_PATH = Path(__file__).resolve().parent / "artifacts" / "backtest_report.json"


def _fetch_day_events(trino_url: str, trino_user: str, day: datetime) -> list[dict]:
    """One day of silver events, ordered for deterministic replay."""
    from trino.dbapi import connect

    parsed = urlparse(trino_url if "://" in trino_url else f"http://{trino_url}")
    conn = connect(
        host=parsed.hostname or "localhost",
        port=parsed.port or 8083,
        user=trino_user,
        catalog="iceberg",
        http_scheme=parsed.scheme or "http",
    )
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT event_id, device_id, event_time, temperature, vibration, status
            FROM iceberg.silver.enriched_events
            WHERE event_time >= ?
              AND event_time <  ?
            ORDER BY event_time
            """,
            (day, day + timedelta(days=1)),
        )
        rows = cursor.fetchall()
        cursor.close()
    finally:
        conn.close()
    return [
        {
            "event_id": r[0],
            "device_id": r[1],
            "event_time": r[2],
            "temperature": r[3],
            "vibration": r[4],
            "status": r[5],
        }
        for r in rows
    ]


def _epoch_ms(value: object) -> int:
    """Trino TIMESTAMP(3) (naive == UTC) or epoch millis -> epoch ms."""
    if isinstance(value, (int, float)):
        return int(value)
    dt = cast(datetime, value)
    dt = dt.replace(tzinfo=UTC) if getattr(dt, "tzinfo", None) is None else dt
    return int(dt.timestamp() * 1000)


def _incident_keys(since: datetime, until: datetime) -> tuple[set[str], int]:
    """(day|device keys, count) of ML/CEP incidents in the window from Postgres."""
    try:
        rows = db.query(
            """
            SELECT entity_id, date_trunc('day', event_time) AS day
            FROM anomaly_incidents
            WHERE event_time >= %s AND event_time < %s
            """,
            (since, until),
        )
    except Exception as exc:  # noqa: BLE001 - incidents table may be unreachable
        log.warning("anomaly_incidents unavailable (%s); precision proxy skipped", exc)
        return set(), -1
    keys = set()
    for row in rows:
        day = row["day"]
        if hasattr(day, "strftime"):
            keys.add(f"{day:%Y-%m-%d}|{row['entity_id']}")
    return keys, len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m models.backtest",
        description="Replay historical silver events through the anomaly detector.",
    )
    parser.add_argument("--days", type=int, default=7, help="lookback in days")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    if not MODEL_PATH.exists():
        print(f"model artifact not found: {MODEL_PATH}", file=sys.stderr)
        print("train it first:  python -m models.train", file=sys.stderr)
        return 2

    import joblib

    model = joblib.load(MODEL_PATH)
    metadata = (
        json.loads(METADATA_PATH.read_text(encoding="utf-8")) if METADATA_PATH.exists() else {}
    )
    bounds = metadata.get("score_bounds") or {}
    low = float(bounds.get("low", -0.5))
    high = float(bounds.get("high", 0.5))
    if high <= low:
        low, high = -0.5, 0.5

    settings = get_settings()
    threshold = 0.75

    now = datetime.now(UTC)
    first_day = (now - timedelta(days=args.days)).replace(hour=0, minute=0, second=0, microsecond=0)

    windows: dict[str, FeatureWindow] = {}
    events_total = 0
    scored_total = 0
    alerts_total = 0
    alert_keys: set[str] = set()
    per_day: list[dict] = []

    for day in (first_day + timedelta(days=i) for i in range(args.days)):
        try:
            events = _fetch_day_events(settings.trino_url, settings.trino_user, day)
        except Exception as exc:  # noqa: BLE001 - surface and stop: no data == no backtest
            print(
                f"backtest aborted: Trino query failed for {day:%Y-%m-%d}: {exc}", file=sys.stderr
            )
            return 2

        day_alert_keys: set[str] = set()
        for event in events:
            device_id = event["device_id"]
            ts_ms = _epoch_ms(event["event_time"])
            window = windows.get(device_id)
            if window is None:
                window = windows[device_id] = FeatureWindow()
            window.add(
                ts_ms,
                temperature=event["temperature"],
                vibration=event["vibration"],
                status=event["status"],
            )
            events_total += 1

            decision = float(model.decision_function([window.vector()])[0])
            score = normalize_decision_score(decision, low, high)
            scored_total += 1
            if score > threshold:
                alerts_total += 1
                key = f"{day:%Y-%m-%d}|{device_id}"
                day_alert_keys.add(key)
                alert_keys.add(key)

        per_day.append(
            {
                "day": f"{day:%Y-%m-%d}",
                "events": len(events),
                "alerts": len(day_alert_keys),
            }
        )
        log.info(
            "day=%s events=%d alerts=%d (cumulative scored=%d)",
            f"{day:%Y-%m-%d}",
            len(events),
            len(day_alert_keys),
            scored_total,
        )

    incident_keys, incident_count = _incident_keys(first_day, now)
    matched = alert_keys & incident_keys

    report = {
        "generated_at": now.isoformat(),
        "model": "IsolationForest",
        "artifact": MODEL_PATH.name,
        "threshold": threshold,
        "score_bounds": {"low": low, "high": high},
        "feature_columns": list(FEATURE_COLUMNS),
        "days_backtested": args.days,
        "events_replayed": events_total,
        "vectors_scored": scored_total,
        "alert_keys_raised": alerts_total,
        "distinct_alert_keys": len(alert_keys),
        "anomaly_incidents_in_window": incident_count,
        "alerts_matching_incidents": len(matched),
        "precision_proxy": (len(matched) / len(alert_keys)) if alert_keys else None,
        "incident_coverage": (len(matched) / incident_count) if incident_count > 0 else None,
        "per_day": per_day,
        "note": (
            "precision proxy: share of raised alert (day|device) keys that coincide with "
            "anomaly_incidents rows; incident_coverage: share of incident days/devices "
            "covered by at least one alert"
        ),
    }

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"\nBacktest report: {REPORT_PATH}")
    print(f"  days                 : {args.days}")
    print(f"  events replayed      : {events_total}")
    print(f"  vectors scored       : {scored_total}")
    print(f"  alerts raised        : {alerts_total} ({len(alert_keys)} distinct day|device)")
    if incident_count >= 0:
        print(f"  incidents in window  : {incident_count}")
        print(f"  alerts matching      : {len(matched)}")
        if report["precision_proxy"] is not None:
            print(f"  precision proxy      : {report['precision_proxy']:.4f}")
        if report["incident_coverage"] is not None:
            print(f"  incident coverage    : {report['incident_coverage']:.4f}")
    else:
        print("  incidents            : unavailable (postgres unreachable or table empty)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
