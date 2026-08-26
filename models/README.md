# ML Anomaly Layer (`models/`)

IsolationForest-based anomaly detection over the device feature stream.

## Pipeline

```
                    batch (Trino -> pandas)
   silver.enriched_events  +  gold.device_metrics_hourly
                |
                v
        models/train.py -----> artifacts/isolation_forest.joblib
                |              artifacts/feature_metadata.json
                |                          |
                | (optional MLflow log)    | load
                v                          v
   enriched.events (Kafka)        models/scoring_service.py  (group: ml-scorer)
        |        |                         |  score > ML_ANOMALY_THRESHOLD
        |        +-- models/feature_extractor.py (group: quality-feature-extractor)
        |                  |
        |                  v
        |          Redis feat:device:{device_id}  (contract section 8, TTL 24h)
        |                  |
        |                  v
        |          feature-store API :8001 (reads Redis)
        v
   historical replay: models/backtest.py --> artifacts/backtest_report.json
```

## Features (DATA_CONTRACTS section 8)

Per device, a sliding event-time window (`models/features.py`, pure Python):

| Feature | Meaning |
|---|---|
| `temp_mean_5m` | rolling mean temperature, 5 min |
| `temp_std_5m` | rolling population std dev, 5 min |
| `temp_delta_5m` | last - first temperature in the 5 min window |
| `vibration_mean_5m` | rolling mean vibration, 5 min |
| `vibration_max_5m` | rolling max vibration, 5 min |
| `error_count_15m` | device_status=error events, 15 min |
| `event_count_5m` | events in the 5 min window |

## Training

```sh
python -m models.train                 # last 7 days via Trino
python -m models.train --days 3
python -m models.train --force-synthetic   # no lakehouse needed (demo)
```

Data sources, in order of preference:

1. `iceberg.silver.enriched_events` aggregated into the exact contract
   features (5-minute per-device buckets; 15-minute trailing error count).
2. `iceberg.gold.device_metrics_hourly` (hourly granularity; approximate
   mapping - a warning is printed).
3. Synthetic data with ~2% injected anomalies (warning printed) so training
   always works, even with empty tables.

Model: `IsolationForest(n_estimators=200, contamination=0.02)`. Artifacts:

* `models/artifacts/isolation_forest.joblib` - the fitted model
* `models/artifacts/feature_metadata.json` - feature columns, params,
  training score percentiles and `score_bounds` (p1/p99 of
  `decision_function`), which the scorer uses for 0..1 normalization.

Validation stats (decision_function percentiles + outlier fraction) are
printed at the end of every training run.

### MLflow

When the server at `MLFLOW_TRACKING_URI_HOST` is reachable, each run logs
params, metrics (score percentiles, outlier fraction) and both artifacts to
the `pulsestream-anomaly-detection` experiment. The block is fully wrapped
in try/except: offline training still completes and saves local artifacts.

## Backtest

```sh
python -m models.backtest              # replay last 7 days
python -m models.backtest --days 3
```

Walks silver events day by day (ordered by event_time) through the same
FeatureWindow + model, then compares raised alert keys (day|device) with
Postgres `anomaly_incidents`:

* `precision_proxy` - share of raised alert keys that coincide with an
  incident row (a proxy, not strict precision: not every alert has a
  recorded incident).
* `incident_coverage` - share of incident days/devices covered by alerts.

Report: `models/artifacts/backtest_report.json`.

## Realtime scoring

```sh
ML_ANOMALY_THRESHOLD=0.75 python -m models.scoring_service
```

* Consumes `enriched.events` (group `ml-scorer`, earliest), builds features
  with an in-memory FeatureWindow and scores each event.
* Normalized score = min-max of `decision_function` over the training
  distribution (`score_bounds` in the metadata), inverted so 1.0 is most
  anomalous. Alerts fire when `score > ML_ANOMALY_THRESHOLD` (env var,
  default 0.75).
* Publishes `AnomalyAlert` (`anomaly_type=ML_ANOMALY`, severity by band) to
  `alerts.anomalies` with subject `alerts.anomalies-value`; `details` carries
  the feature values, raw decision value and threshold as JSON.
* Metrics on :9106 - `pulse_ml_scores` histogram,
  `pulse_ml_alerts_total{severity}` counter.

Severity bands: >=0.95 critical, >=0.85 high, >=0.75 medium, else low.

The service exits with a clear message when the model artifact is missing -
run `python -m models.train` first.

## Feature extractor service

```sh
python -m models.feature_extractor
```

Consumes `enriched.events` (group `quality-feature-extractor`, earliest) and
writes the `feat:device:{device_id}` Redis hash (contract section 7/8) with
a 24h TTL after every event. Metrics on :9104 -
`pulse_features_updated_total{topic}` and
`pulse_processing_latency_seconds{topic}`.

## Threshold tuning guidance

`ML_ANOMALY_THRESHOLD` (default 0.75) is on the normalized 0..1 scale:

* **Too many alerts (alert fatigue):** raise toward 0.85-0.9. Only the most
  extreme decision_function values clear the bar; severity bands still rank
  what gets through.
* **Missing real incidents:** lower toward 0.6-0.7 and re-run
  `models/backtest.py` to see the precision proxy / incident coverage
  trade-off before going live.
* The normalized scale is anchored to the training distribution (p1..p99).
  After retraining with materially different data, check the printed score
  percentiles and re-tune: the same 0.75 means "same relative position in
  the distribution", not the same raw score.
* Keep `contamination=0.02` roughly aligned with the true anomaly rate;
  large mismatches shift decision_function and the p1/p99 bounds together.
