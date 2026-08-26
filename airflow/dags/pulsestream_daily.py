"""PulseStream daily batch DAG: quality suite -> dbt gold -> snapshot report.

Schedule: @daily, catchup=False, 2 retries per task.

Task graph:
    run_quality_suite -> build_gold -> snapshot_report

Failure policy:
    The quality suite is a gate that REPORTS, not one that blocks: if it
    fails, `build_gold` still runs (trigger_rule=ALL_DONE) so the daily
    gold refresh is never skipped because of a soft quality issue, but the
    failure is surfaced via `on_failure_callback` (logged + XCom record).

Environment assumptions (see airflow/README.md):
    * DAG code runs inside the compose Airflow containers where the repo is
      mounted read-only at /opt/pulsestream and PYTHONPATH=/opt/pulsestream.
    * `python`, `dbt` and the `trino` driver are baked into the Airflow image.
    * Trino/Postgres are reached via .env values; no Airflow connections are
      required for these tasks.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.models.taskinstance import TaskInstance
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from airflow import DAG

log = logging.getLogger("pulsestream.daily")

# Shared failure callback: quality gate failures must be visible even though
# they do not block the gold build.
QUALITY_FAILURE_XCOM_KEY = "quality_failure"


def _on_quality_failure(context: Any) -> None:
    """Log + record a quality-suite failure without blocking downstream."""
    ti: TaskInstance = context.get("task_instance") or context["ti"]
    exception = context.get("exception")
    log.error(
        "QUALITY GATE FAILED: task=%s run_id=%s exception=%s -- build_gold will "
        "still run (trigger_rule=ALL_DONE); investigate before trusting gold.",
        getattr(ti, "task_id", "?"),
        getattr(ti, "run_id", "?"),
        exception,
    )
    try:
        ti.xcom_push(key=QUALITY_FAILURE_XCOM_KEY, value=str(exception)[:2000])
    except Exception:  # noqa: BLE001 - XCom push must never mask the failure
        log.warning("could not push %s XCom", QUALITY_FAILURE_XCOM_KEY)


WORKDIR = "/opt/pulsestream"

default_args = {
    "owner": "pulsestream",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}

with DAG(
    dag_id="pulsestream_daily",
    description="Daily: data-quality suite, dbt gold build, Iceberg snapshot report",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["pulsestream", "daily", "quality", "gold"],
) as dag:
    run_quality_suite = BashOperator(
        task_id="run_quality_suite",
        bash_command="python -m quality.run_suite --strict",
        cwd=WORKDIR,
        on_failure_callback=_on_quality_failure,
        doc_md="Run the Great-Expectations-style quality suite in strict mode. "
        "Results land in Postgres (quality_results / quality_scores).",
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command="cd /opt/pulsestream/dbt && dbt deps && dbt run --profiles-dir .",
        # Run even when the quality suite failed: gold refresh must not be
        # skipped by a soft gate, but the failure is reported above.
        trigger_rule=TriggerRule.ALL_DONE,
        doc_md="Materialize gold models (device_metrics_hourly, region_metrics_hourly, "
        "anomaly_summary_daily, daily_revenue) on top of Iceberg silver.",
    )

    def _snapshot_report(**context: Any) -> dict[str, Any]:
        """Query Iceberg snapshot metadata and log per-table snapshot counts.

        Reuses the exact Trino SQL from scripts/iceberg_maintenance.py (--list)
        by importing its helpers. If the `trino` driver is somehow unavailable
        in the runtime, falls back to invoking the script with --list.
        """
        counts: dict[str, int] = {}
        try:
            from scripts.iceberg_maintenance import TABLES, connect, run
            from shared.config import get_settings

            conn = connect(get_settings())
            try:
                for table in TABLES:
                    rows = run(
                        conn,
                        f"SELECT snapshot_id, committed_at FROM {table}.snapshots "
                        "ORDER BY committed_at DESC LIMIT 20",
                    )
                    counts[table] = len(rows)
                    log.info("%s: %d snapshots (last 20 window)", table, len(rows))
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 - degrade to subprocess fallback
            log.warning("in-process snapshot query failed (%s); falling back to subprocess", exc)
            import subprocess

            proc = subprocess.run(
                ["python", "scripts/iceberg_maintenance.py", "--list"],
                cwd=WORKDIR,
                capture_output=True,
                text=True,
                timeout=600,
            )
            log.info("iceberg_maintenance --list rc=%d\n%s", proc.returncode, proc.stdout[-4000:])
            if proc.returncode != 0:
                raise RuntimeError(
                    f"iceberg_maintenance --list failed: {proc.stderr[-2000:]}"
                ) from exc

        summary = {
            "tables": len(counts),
            "snapshots": counts,
            "generated_at": datetime.now(UTC).isoformat(),
        }
        log.info("snapshot report: %s", json.dumps(summary, default=str))
        context["ti"].xcom_push(key="snapshot_report", value=summary)
        return summary

    snapshot_report = PythonOperator(
        task_id="snapshot_report",
        python_callable=_snapshot_report,
        doc_md="List Iceberg snapshots per table (last 20 each) and log counts. "
        "Evidence that time-travel retention is intact after the daily run.",
    )

    run_quality_suite >> build_gold >> snapshot_report
