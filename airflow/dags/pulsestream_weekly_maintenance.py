"""PulseStream weekly maintenance DAG: Iceberg upkeep + ML retrain cycle.

Schedule: @weekly, catchup=False.

Task graph (strictly sequential -- each step presumes the previous one):
    expire_snapshots -> compact -> train_model -> backtest

  1. expire_snapshots -- drop Iceberg snapshots older than 7 days
     (scripts/iceberg_maintenance.py --expire --retain-days 7)
  2. compact          -- rewrite small data files
     (scripts/iceberg_maintenance.py --compact)
  3. train_model      -- retrain the IsolationForest anomaly model from gold
     features and log it to MLflow (python -m models.train)
  4. backtest         -- backtest the freshly trained detector on historical
     gold data (python -m models.backtest)

Environment assumptions: repo mounted read-only at /opt/pulsestream,
PYTHONPATH=/opt/pulsestream (see airflow/README.md).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

WORKDIR = "/opt/pulsestream"

default_args = {
    "owner": "pulsestream",
    "depends_on_past": False,
    # Maintenance jobs are long and occasionally hit transient Trino/MLflow
    # hiccups: one retry with a generous delay is the sensible middle ground.
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=90),
}

with DAG(
    dag_id="pulsestream_weekly_maintenance",
    description="Weekly: Iceberg snapshot expiry + compaction, ML retrain + backtest",
    schedule="@weekly",
    start_date=datetime(2026, 1, 4),  # first run on a Sunday
    catchup=False,
    default_args=default_args,
    tags=["pulsestream", "weekly", "maintenance", "iceberg", "ml"],
) as dag:
    expire_snapshots = BashOperator(
        task_id="expire_snapshots",
        bash_command="python scripts/iceberg_maintenance.py --expire --retain-days 7",
        cwd=WORKDIR,
        doc_md="Expire Iceberg snapshots older than 7 days on all bronze/silver tables. "
        "Retention floor is enforced by the table properties (min 5 snapshots).",
    )

    compact = BashOperator(
        task_id="compact",
        bash_command="python scripts/iceberg_maintenance.py --compact",
        cwd=WORKDIR,
        doc_md="Rewrite small Parquet files (optimize, 1MB threshold) on all "
        "bronze/silver tables so Trino/Spark scans stay fast.",
    )

    train_model = BashOperator(
        task_id="train_model",
        bash_command="python -m models.train",
        cwd=WORKDIR,
        doc_md="Retrain the IsolationForest anomaly detector from gold features; "
        "the run and model version are tracked in MLflow.",
    )

    backtest = BashOperator(
        task_id="backtest",
        bash_command="python -m models.backtest",
        cwd=WORKDIR,
        doc_md="Backtest the detector against historical gold data; precision/recall "
        "are logged next to the training run in MLflow.",
    )

    expire_snapshots >> compact >> train_model >> backtest
