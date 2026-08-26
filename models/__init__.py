"""PulseStream ML anomaly layer.

Modules:
    features         -- pure-Python sliding-window feature computation
    feature_extractor-- enriched.events -> Redis feature store writer
    train            -- batch IsolationForest training (Trino -> pandas -> joblib)
    scoring_service  -- realtime scoring + ML_ANOMALY alert publisher
    backtest         -- historical replay + precision-proxy report

See models/README.md for the pipeline and run instructions.
"""
