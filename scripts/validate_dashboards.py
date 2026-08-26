"""One-off validation: Grafana dashboard JSONs parse + use known metrics."""

import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DASH_DIR = ROOT / "infra" / "docker" / "grafana" / "provisioning" / "dashboards"

# Metrics actually emitted by the codebase or by scraped exporters.
KNOWN = {
    "pulse_events_total",
    "pulse_producer_up",
    "pulse_api_requests_total",
    "pulse_api_latency_seconds",
    "pulse_ingest_events_total",
    "pulse_sink_records_total",
    "pulse_sink_lag_seconds",
    "pulse_anomalies_total",
    "pulse_quality_score",
    "pulse_quality_checks_total",
    "pulse_features_updated_total",
    "pulse_processing_latency_seconds",
    "pulse_ml_scores",
    "pulse_ml_alerts_total",
    "kafka_consumergroup_lag_sum",
    "kafka_topic_partition_current_offset",
    "flink_jobmanager_numRunningJobs",
    "flink_jobmanager_job_numberOfCompletedCheckpoints",
    "flink_jobmanager_job_lastCheckpointDuration",
    "up",
}
SUFFIXES = ("_bucket", "_sum", "_count", "_total")

problems = []


def collect_exprs(obj: object, exprs: list[str]) -> None:
    """Recursively collect every ``expr`` value in a JSON document."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key == "expr" and isinstance(value, str):
                exprs.append(value)
            else:
                collect_exprs(value, exprs)
    elif isinstance(obj, list):
        for item in obj:
            collect_exprs(item, exprs)


for path in sorted(DASH_DIR.glob("*.json")):
    if path.name == "dashboards.yml":
        continue
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        problems.append(f"{path.name}: INVALID JSON: {exc}")
        continue
    exprs: list[str] = []
    collect_exprs(doc, exprs)
    print(f"OK {path.name}: valid JSON, {len(exprs)} exprs")
    for expr in exprs:
        # strip quoted label values and [time ranges] so only metric names remain
        cleaned = re.sub(r'"[^"]*"', " ", expr)
        cleaned = re.sub(r"\[[^\]]*\]", " ", cleaned)
        for name in re.findall(r"[a-zA-Z_:][a-zA-Z0-9_:]*", cleaned):
            if name in KNOWN or name in {
                "by",
                "sum",
                "rate",
                "increase",
                "max",
                "avg",
                "min",
                "histogram_quantile",
                "count",
                "le",
                "without",
                "on",
                "ignoring",
                "group_left",
                "group_right",
                "offset",
                "label_replace",
                "sort_desc",
                "topk",
                "and",
                "or",
                "s",
                "m",
                "h",
                "d",
                "w",
            }:
                continue
            base = name
            for suffix in SUFFIXES:
                if name.endswith(suffix):
                    base = name[: -len(suffix)]
                    break
            if base in KNOWN or name.startswith(
                (
                    "$__",
                    "topic",
                    "consumergroup",
                    "status",
                    "severity",
                    "anomaly_type",
                    "dataset",
                    "job",
                    "model",
                    "jobname",
                    "region",
                )
            ):
                continue
            problems.append(f"{path.name}: unknown metric-ish token {name!r} in: {expr}")

if problems:
    print("\nPROBLEMS:")
    for p in problems:
        print(" -", p)
    sys.exit(1)
print("\nAll dashboards valid, all metrics accounted for.")
