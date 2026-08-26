"""Batch training of the IsolationForest anomaly detector.

Builds the training matrix from the lakehouse via Trino:

1. Primary source: ``iceberg.silver.enriched_events`` aggregated into exact
   contract section 8 features (5-minute per-device buckets, 15-minute
   trailing error count).
2. Fallback: ``iceberg.gold.device_metrics_hourly`` (coarser hourly
   granularity; approximate mapping, printed as a warning).
3. Last resort: synthetic data generated with numpy (printed as a warning)
   so the training path always produces an artifact for demos.

Fits ``IsolationForest(n_estimators=200, contamination=0.02)``, saves
``models/artifacts/isolation_forest.joblib`` + ``feature_metadata.json``
(feature columns, params, training score distribution bounds used for
0..1 normalization by the scorer/backtest) and logs everything to MLflow
when ``MLFLOW_TRACKING_URI(_HOST)`` is reachable -- offline training still
works because the MLflow block is fully wrapped in try/except.

Usage:
    python -m models.train                 # last 7 days of silver data
    python -m models.train --days 3
    python -m models.train --force-synthetic
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

import numpy as np
import pandas as pd

from models.features import FEATURE_COLUMNS
from shared.config import get_settings

log = logging.getLogger("pulsestream.models.train")

ARTIFACT_DIR = Path(__file__).resolve().parent / "artifacts"
MODEL_PATH = ARTIFACT_DIR / "isolation_forest.joblib"
METADATA_PATH = ARTIFACT_DIR / "feature_metadata.json"

MODEL_NAME = "IsolationForest"
N_ESTIMATORS = 200
CONTAMINATION = 0.02
RANDOM_STATE = 42
SYNTHETIC_ROWS = 20_000


# ---------------------------------------------------------------------------
# Data sources
# ---------------------------------------------------------------------------
def _trino_dataframe(trino_url: str, trino_user: str, sql: str) -> pd.DataFrame:
    """Run one Trino SQL statement and return the result as a DataFrame."""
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
        cursor.execute(sql)
        rows = cursor.fetchall()
        columns = [d[0] for d in cursor.description]
        cursor.close()
        return pd.DataFrame(rows, columns=columns)
    finally:
        conn.close()


def silver_training_frame(trino_url: str, trino_user: str, days: int) -> pd.DataFrame:
    """Exact contract section 8 features aggregated from silver.enriched_events."""
    sql = f"""
        WITH buckets AS (
            SELECT
                device_id,
                date_trunc('minute', event_time)
                    - (minute(event_time) % 5) * INTERVAL '1' MINUTE AS window_start,
                AVG(temperature)                                    AS temp_mean_5m,
                COALESCE(STDDEV_POP(temperature), 0)                AS temp_std_5m,
                COALESCE(MAX_BY(temperature, event_time)
                       - MIN_BY(temperature, event_time), 0)        AS temp_delta_5m,
                COALESCE(AVG(vibration), 0)                         AS vibration_mean_5m,
                COALESCE(MAX(vibration), 0)                         AS vibration_max_5m,
                COUNT(*)                                            AS event_count_5m,
                COUNT_IF(event_type = 'device_status'
                         AND status = 'error')                      AS error_count_5m
            FROM iceberg.silver.enriched_events
            WHERE event_time >= CURRENT_TIMESTAMP - INTERVAL '{days}' DAY
            GROUP BY 1, 2
        )
        SELECT
            temp_mean_5m,
            temp_std_5m,
            temp_delta_5m,
            vibration_mean_5m,
            vibration_max_5m,
            SUM(error_count_5m) OVER (
                PARTITION BY device_id
                ORDER BY window_start
                RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW
            )                                                       AS error_count_15m,
            event_count_5m
        FROM buckets
        WHERE event_count_5m > 0
    """
    return _trino_dataframe(trino_url, trino_user, sql)


def gold_training_frame(trino_url: str, trino_user: str, days: int) -> pd.DataFrame:
    """Approximate features from gold.device_metrics_hourly (coarser granularity)."""
    df = _trino_dataframe(
        trino_url,
        trino_user,
        f"""
        SELECT
            avg_temperature, max_temperature, avg_vibration, event_count, error_count
        FROM iceberg.gold.device_metrics_hourly
        WHERE window_start >= CURRENT_TIMESTAMP - INTERVAL '{days}' DAY
        """,
    )
    if df.empty:
        return df
    frame = pd.DataFrame(
        {
            "temp_mean_5m": df["avg_temperature"].fillna(0.0),
            # hourly rollups carry no variance - approximate from the mean/max gap
            "temp_std_5m": (
                df["max_temperature"].fillna(0.0) - df["avg_temperature"].fillna(0.0)
            ).clip(lower=0)
            / 2.0,
            "temp_delta_5m": df["max_temperature"].fillna(0.0) - df["avg_temperature"].fillna(0.0),
            "vibration_mean_5m": df["avg_vibration"].fillna(0.0),
            "vibration_max_5m": df["avg_vibration"].fillna(0.0) * 1.5,
            "error_count_15m": df["error_count"].fillna(0),
            "event_count_5m": (df["event_count"].fillna(0) / 12.0),
        }
    )
    log.warning(
        "using gold.device_metrics_hourly: hourly granularity approximates the 5m feature contract"
    )
    return frame


def synthetic_training_frame(rows: int = SYNTHETIC_ROWS) -> pd.DataFrame:
    """Generate a plausible feature matrix with ~2% injected anomalies."""
    rng = np.random.default_rng(RANDOM_STATE)
    n = rows
    temp_mean = rng.normal(60.0, 8.0, n)
    temp_std = np.abs(rng.normal(1.5, 0.5, n))
    temp_delta = rng.normal(0.0, 2.0, n)
    vibration_mean = np.abs(rng.normal(10.0, 2.0, n))
    vibration_max = vibration_mean + np.abs(rng.normal(3.0, 1.0, n))
    error_count = rng.poisson(0.1, n)
    event_count = rng.poisson(60.0, n).clip(1)

    anomalies = rng.random(n) < CONTAMINATION
    count = int(anomalies.sum())
    temp_std[anomalies] += rng.uniform(5.0, 20.0, count)
    temp_delta[anomalies] += rng.choice([-1, 1], count) * rng.uniform(10.0, 40.0, count)
    vibration_max[anomalies] += rng.uniform(10.0, 30.0, count)
    error_count[anomalies] += rng.poisson(3.0, count)

    frame = pd.DataFrame(
        {
            "temp_mean_5m": temp_mean,
            "temp_std_5m": temp_std,
            "temp_delta_5m": temp_delta,
            "vibration_mean_5m": vibration_mean,
            "vibration_max_5m": vibration_max,
            "error_count_15m": error_count,
            "event_count_5m": event_count,
        }
    )
    log.warning("generated %d synthetic training rows (%d injected anomalies)", n, count)
    return frame


def build_training_matrix(days: int, force_synthetic: bool = False) -> tuple[pd.DataFrame, str]:
    """Return (frame with FEATURE_COLUMNS, source name).

    Falls back silver -> gold -> synthetic. Training on synthetic data is
    only useful for demos: unless ``force_synthetic`` was requested
    explicitly (or PULSESTREAM_ALLOW_SYNTHETIC_TRAINING=1), a lakehouse
    failure aborts training instead of silently shipping a noise-fit model.
    """
    allow_synthetic_env = os.getenv("PULSESTREAM_ALLOW_SYNTHETIC_TRAINING") == "1"
    if force_synthetic:
        return synthetic_training_frame(), "synthetic"
    settings = get_settings()
    try:
        frame = silver_training_frame(settings.trino_url, settings.trino_user, days)
        if not frame.empty:
            log.info("training matrix: %d rows from silver.enriched_events", len(frame))
            return frame[list(FEATURE_COLUMNS)], "silver.enriched_events"
        log.warning("silver.enriched_events returned no rows (last %d days)", days)
    except Exception as exc:  # noqa: BLE001 - fall through to gold/synthetic
        log.warning("silver query failed (%s); trying gold", exc)
    try:
        frame = gold_training_frame(settings.trino_url, settings.trino_user, days)
        if not frame.empty:
            log.info("training matrix: %d rows from gold.device_metrics_hourly", len(frame))
            return frame[list(FEATURE_COLUMNS)], "gold.device_metrics_hourly"
        log.warning("gold.device_metrics_hourly returned no rows")
    except Exception as exc:  # noqa: BLE001
        log.warning("gold query failed: %s", exc)
    if not allow_synthetic_env:
        raise SystemExit(
            "no real training data available from the lakehouse; refusing to "
            "train on synthetic rows. Fix Trino/Iceberg and retry, pass "
            "--force-synthetic explicitly, or set "
            "PULSESTREAM_ALLOW_SYNTHETIC_TRAINING=1 for demo environments."
        )
    return synthetic_training_frame(), "synthetic"


# ---------------------------------------------------------------------------
# MLflow (best-effort)
# ---------------------------------------------------------------------------
def log_to_mlflow(metadata: dict, percentiles: dict[str, float]) -> None:
    """Log params/metrics/artifacts to MLflow; never raise (offline-safe)."""
    settings = get_settings()
    try:
        import mlflow

        mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
        mlflow.set_experiment("pulsestream-anomaly-detection")
        with mlflow.start_run(run_name=f"isolation-forest-{metadata['source']}"):
            mlflow.log_params(
                {
                    "model": MODEL_NAME,
                    "n_estimators": N_ESTIMATORS,
                    "contamination": CONTAMINATION,
                    "random_state": RANDOM_STATE,
                    "source": metadata["source"],
                    "n_samples": metadata["n_samples"],
                    "features": ",".join(FEATURE_COLUMNS),
                }
            )
            mlflow.log_metrics(
                {
                    "score_p10": percentiles["p10"],
                    "score_p50": percentiles["p50"],
                    "score_p90": percentiles["p90"],
                    "outlier_fraction": metadata["outlier_fraction"],
                }
            )
            mlflow.log_artifact(str(MODEL_PATH))
            mlflow.log_artifact(str(METADATA_PATH))
        log.info("logged run to MLflow at %s", settings.mlflow_tracking_uri)
    except Exception as exc:  # noqa: BLE001 - MLflow is optional
        log.warning("MLflow logging skipped (unreachable or uninstalled): %s", exc)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m models.train",
        description="Train the PulseStream IsolationForest anomaly detector.",
    )
    parser.add_argument("--days", type=int, default=7, help="lakehouse lookback in days")
    parser.add_argument(
        "--force-synthetic",
        action="store_true",
        help="skip lakehouse queries and train on synthetic data",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    try:
        from sklearn.ensemble import IsolationForest
    except ImportError as exc:
        print(f"scikit-learn is required: {exc}", file=sys.stderr)
        print("run: pip install -r requirements.txt", file=sys.stderr)
        return 2

    frame, source = build_training_matrix(days=args.days, force_synthetic=args.force_synthetic)
    matrix = frame[list(FEATURE_COLUMNS)].astype(float)
    log.info(
        "fitting %s on %d samples x %d features (source=%s)",
        MODEL_NAME,
        len(matrix),
        len(FEATURE_COLUMNS),
        source,
    )

    model = IsolationForest(
        n_estimators=N_ESTIMATORS,
        contamination=CONTAMINATION,
        random_state=RANDOM_STATE,
    )
    model.fit(matrix)

    scores = model.decision_function(matrix)
    outlier_fraction = float((model.predict(matrix) == -1).mean())
    pct_levels = (1, 5, 10, 25, 50, 75, 90, 95, 99)
    percentiles = {f"p{p}": float(np.percentile(scores, p)) for p in pct_levels}

    print(f"\nTraining source       : {source}")
    print(f"Samples               : {len(matrix)}")
    print(f"Outlier fraction      : {outlier_fraction:.4f} (contamination={CONTAMINATION})")
    print("decision_function distribution:")
    for key, value in percentiles.items():
        print(f"  {key:>3}: {value:>10.4f}")

    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    import joblib

    joblib.dump(model, MODEL_PATH)

    metadata = {
        "model": MODEL_NAME,
        "source": source,
        "feature_columns": list(FEATURE_COLUMNS),
        "params": {
            "n_estimators": N_ESTIMATORS,
            "contamination": CONTAMINATION,
            "random_state": RANDOM_STATE,
        },
        "n_samples": int(len(matrix)),
        "outlier_fraction": outlier_fraction,
        # 0..1 normalization bounds for score_samples/decision_function
        "score_bounds": {"low": percentiles["p1"], "high": percentiles["p99"]},
        "score_percentiles": percentiles,
        "trained_at": datetime.now(UTC).isoformat(),
        "artifact": MODEL_PATH.name,
    }
    METADATA_PATH.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print(f"\nSaved model      : {MODEL_PATH}")
    print(f"Saved metadata   : {METADATA_PATH}")

    log_to_mlflow(metadata, percentiles)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
