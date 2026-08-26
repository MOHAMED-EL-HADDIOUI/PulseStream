"""Collect PulseStream runtime status from REAL checks only.

No hardcoded results: every service state and every payload check runs
against the live stack (docker inspect + TCP/HTTP/DB probes) and writes

    artifacts/runtime/platform-status.json

Usage:
    python scripts/platform_status.py [--out artifacts/runtime/platform-status.json]
"""

from __future__ import annotations

import argparse
import json
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = str(REPO_ROOT / "infra" / "docker" / "docker-compose.yml")
TIMEOUT = 6.0

# service name -> container name (project prefix is "docker")
CONTAINERS = {
    "kafka": "docker-kafka-1",
    "registry_db": "docker-registry-db-1",
    "schema_registry": "docker-schema-registry-1",
    "postgres": "docker-postgres-1",
    "minio": "docker-minio-1",
    "clickhouse": "docker-clickhouse-1",
    "redis": "docker-redis-1",
    "jobmanager": "docker-jobmanager-1",
    "taskmanager": "docker-taskmanager-1",
    "spark_master": "docker-spark-master-1",
    "spark_worker": "docker-spark-worker-1",
    "trino": "docker-trino-1",
    "api": "docker-api-1",
    "feature_store": "docker-feature-store-1",
    "ingest": "docker-ingest-1",
    "dashboard": "docker-dashboard-1",
    "quality_service": "docker-quality-service-1",
    "airflow_init": "docker-airflow-init-1",
    "airflow_webserver": "docker-airflow-webserver-1",
    "airflow_scheduler": "docker-airflow-scheduler-1",
    "mlflow": "docker-mlflow-1",
    "prometheus": "docker-prometheus-1",
    "grafana": "docker-grafana-1",
    "kafka_exporter": "docker-kafka-exporter-1",
    "node_exporter": "docker-node-exporter-1",
    "otel_collector": "docker-otel-collector-1",
}


def _docker_inspect(container: str) -> dict | None:
    try:
        out = subprocess.run(
            [
                "docker",
                "inspect",
                "--format",
                "{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}",
                container,
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
    except Exception:  # noqa: BLE001
        return None
    if out.returncode != 0 or not out.stdout.strip():
        return None
    state, health = out.stdout.strip().split("|")
    if state == "running":
        status = {"healthy": "healthy", "unhealthy": "unhealthy", "starting": "starting"}.get(
            health, "running"
        )
    elif state == "exited":
        status = "exited"
    else:
        status = state
    return {"state": state, "health": health, "status": status}


def service_states() -> dict[str, str]:
    result: dict[str, str] = {}
    for svc, container in CONTAINERS.items():
        info = _docker_inspect(container)
        result[svc] = info["status"] if info else "absent"
    return result


def tcp_ok(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=TIMEOUT):
            return True
    except OSError:
        return False


def http_ok(url: str, expect_in_body: str | None = None) -> tuple[bool, str]:
    try:
        resp = requests.get(url, timeout=TIMEOUT)
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)[:120]
    body = resp.text[:300]
    if expect_in_body and expect_in_body not in resp.text:
        return False, f"status={resp.status_code} body missing {expect_in_body!r}"
    if resp.status_code >= 400:
        return False, f"status={resp.status_code}"
    return True, f"status={resp.status_code} {body.splitlines()[0][:80] if body else ''}"


def check_topics() -> dict:
    import yaml
    from confluent_kafka.admin import AdminClient

    from shared.config import get_settings

    spec = yaml.safe_load((REPO_ROOT / "contracts" / "topics.yaml").read_text(encoding="utf-8"))
    expected = {t["name"] for t in spec["topics"]}
    admin = AdminClient({"bootstrap.servers": get_settings().kafka_bootstrap})
    topics = admin.list_topics(timeout=10).topics
    missing = sorted(expected - set(topics))
    return {
        "ok": not missing,
        "expected": len(expected),
        "present": len(expected & set(topics)),
        "missing": missing,
        "partitions": {t: len(topics[t].partitions) for t in sorted(expected & set(topics))},
    }


def check_schemas() -> dict:
    from shared.config import get_settings

    url = get_settings().schema_registry_ccompat.rstrip("/")
    subjects = requests.get(f"{url}/subjects", timeout=TIMEOUT).json()
    versions: dict[str, list[int]] = {}
    for subj in subjects:
        versions[subj] = requests.get(f"{url}/subjects/{subj}/versions", timeout=TIMEOUT).json()
    evolved = sorted(s for s, v in versions.items() if len(v) > 1)
    return {"ok": len(subjects) >= 8, "subjects": sorted(subjects), "evolved": evolved}


def check_postgres() -> dict:
    import psycopg2

    from shared.config import get_settings

    s = get_settings()  # credentials come from the env contract (.env), never from code
    conn = psycopg2.connect(
        host=s.postgres_host,
        port=s.postgres_port,
        user=s.postgres_user,
        password=s.postgres_password,
        dbname=s.postgres_db,
        connect_timeout=5,
    )
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='public'")
    tables = cur.fetchone()[0]
    conn.close()
    return {"ok": tables > 0, "tables": tables}


def check_clickhouse() -> dict:
    ping = requests.get("http://localhost:8123/ping", timeout=TIMEOUT)
    rows = (
        requests.post(
            "http://localhost:8123/",
            params={
                "query": "SELECT name, total_rows FROM system.tables WHERE database='pulsestream' ORDER BY name"
            },
            timeout=TIMEOUT,
        )
        .text.strip()
        .splitlines()
    )
    tables = {}
    for line in rows:
        if line:
            name, _, n = line.partition("\t")
            tables[name] = int(n or 0)
    need = {"metrics_realtime", "anomalies", "events_wide"}
    return {"ok": ping.status_code == 200 and need <= set(tables), "tables": tables}


def check_minio_bucket() -> dict:
    resp = requests.get("http://localhost:9000/minio/health/live", timeout=TIMEOUT)
    return {"ok": resp.status_code == 200, "live_probe": resp.status_code}


def check_redis_state() -> dict:
    import redis as redis_lib

    client = redis_lib.Redis.from_url("redis://localhost:6379/0", socket_timeout=5)
    pong = client.ping()
    keys = client.dbsize()
    return {"ok": bool(pong), "dbsize": keys}


def check_flink() -> dict:
    overview = requests.get("http://localhost:8084/overview", timeout=TIMEOUT).json()
    jobs = requests.get("http://localhost:8084/jobs/overview", timeout=TIMEOUT).json()["jobs"]
    detail = []
    for job in jobs:
        jid = job["id"]
        info = requests.get(f"http://localhost:8084/jobs/{jid}", timeout=TIMEOUT).json()
        cp = requests.get(f"http://localhost:8084/jobs/{jid}/checkpoints", timeout=TIMEOUT).json()
        counts = cp.get("counts", {})
        latest = (cp.get("latest", {}) or {}).get("completed") or {}
        detail.append(
            {
                "name": info.get("name"),
                "state": info.get("state"),
                "start_time": datetime.fromtimestamp(
                    info.get("start-time", 0) / 1000, UTC
                ).isoformat(),
                "duration_sec": round(info.get("duration", 0) / 1000, 1),
                "restarts": info.get("restart-count", 0),
                "parallelism": info.get("parallelism"),
                "checkpoints_completed": counts.get("completed", 0),
                "checkpoints_failed": counts.get("failed", 0),
                "last_checkpoint_ms": latest.get("end_to_end_duration"),
                "last_checkpoint_size_bytes": latest.get("state_size"),
            }
        )
    running_jobs = sum(1 for d in detail if d["state"] == "RUNNING")
    return {
        "ok": running_jobs == len(jobs) and len(jobs) >= 5,
        "jobs_running": overview.get("jobs-running"),
        "taskmanagers": overview.get("taskmanagers"),
        "slots_total": overview.get("slots-total"),
        "jobs": detail,
    }


def check_trino() -> dict:
    info = requests.get("http://localhost:8083/v1/info", timeout=TIMEOUT).json()
    if info.get("starting"):
        return {"ok": False, "detail": "still starting"}
    return {
        "ok": True,
        "version": info.get("nodeVersion", {}).get("version"),
        "uptime": info.get("uptime"),
    }


def check_iceberg() -> dict:
    import trino

    conn = trino.dbapi.connect(host="localhost", port=8083, user="pulse")
    cur = conn.cursor()
    schemas = {}
    for schema in ("bronze", "silver", "gold"):
        cur.execute(
            "SELECT table_name FROM iceberg.information_schema.tables "
            "WHERE table_schema = ? ORDER BY 1",
            (schema,),
        )
        schemas[schema] = [row[0] for row in cur.fetchall()]
    ok = all(schemas.values())
    return {"ok": ok, "schemas": schemas}


def check_spark() -> dict:
    resp = requests.get("http://localhost:18080/json/", timeout=TIMEOUT)
    data = resp.json()
    workers = data.get("workers", [])
    return {
        "ok": data.get("status") == "ALIVE" and any(w.get("state") == "ALIVE" for w in workers),
        "master_status": data.get("status"),
        "workers": len(workers),
        "workers_alive": sum(1 for w in workers if w.get("state") == "ALIVE"),
        "apps": len(data.get("activeapps", [])),
    }


def check_api() -> dict:
    health = requests.get("http://localhost:8002/health", timeout=TIMEOUT).json()
    comps = {name: comp.get("status") for name, comp in health.get("components", {}).items()}
    metrics = requests.get("http://localhost:9102/metrics", timeout=TIMEOUT).text
    return {
        "ok": health.get("status") == "ok" and all(v == "ok" for v in comps.values()),
        "components": comps,
        "api_metrics_up": "pulse_api_requests_total" in metrics,
    }


def check_dashboard() -> dict:
    resp = requests.get("http://localhost:3000/", timeout=TIMEOUT)
    ok = resp.status_code == 200 and 'id="root"' in resp.text
    return {"ok": ok, "status": resp.status_code, "has_root": 'id="root"' in resp.text}


def check_grafana() -> dict:
    resp = requests.get("http://localhost:3001/api/health", timeout=TIMEOUT).json()
    return {"ok": resp.get("database") == "ok", "version": resp.get("version")}


def check_prometheus() -> dict:
    resp = requests.get("http://localhost:9090/api/v1/targets", timeout=TIMEOUT).json()
    active = resp.get("data", {}).get("activeTargets", [])
    up = sum(1 for t in active if t.get("health") == "up")
    return {
        "ok": len(active) > 0 and up == len(active),
        "targets_total": len(active),
        "targets_up": up,
        "down": [t["labels"].get("job") for t in active if t.get("health") != "up"],
    }


def check_airflow() -> dict:
    resp = requests.get("http://localhost:8086/health", timeout=TIMEOUT)
    return {"ok": resp.status_code == 200, "status": resp.status_code, "body": resp.text[:120]}


def check_mlflow() -> dict:
    ok, detail = http_ok("http://localhost:5001/health")
    return {"ok": ok, "detail": detail}


CHECKS = {
    "topics": check_topics,
    "schemas": check_schemas,
    "postgres": check_postgres,
    "clickhouse": check_clickhouse,
    "minio": check_minio_bucket,
    "redis": check_redis_state,
    "flink": check_flink,
    "trino": check_trino,
    "iceberg": check_iceberg,
    "spark": check_spark,
    "api": check_api,
    "dashboard": check_dashboard,
    "grafana": check_grafana,
    "prometheus": check_prometheus,
    "airflow": check_airflow,
    "mlflow": check_mlflow,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="artifacts/runtime/platform-status.json")
    parser.add_argument(
        "--skip", default="", help="comma-separated check names to skip (profiles not up yet)"
    )
    args = parser.parse_args(argv)
    skip = {s.strip() for s in args.skip.split(",") if s.strip()}

    sys.path.insert(0, str(REPO_ROOT))

    services = service_states()
    checks: dict[str, dict] = {}
    for name, fn in CHECKS.items():
        if name in skip:
            checks[name] = {"ok": False, "skipped": True}
            continue
        started = time.monotonic()
        try:
            checks[name] = fn()
        except Exception as exc:  # noqa: BLE001
            checks[name] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:200]}
        checks[name]["elapsed_ms"] = round((time.monotonic() - started) * 1000)

    report = {
        "timestamp": datetime.now(UTC).isoformat(),
        "docker": subprocess.run(
            ["docker", "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=20,
        ).stdout.strip(),
        "services": services,
        "checks": checks,
        "summary": {
            "services_healthy": sum(1 for v in services.values() if v == "healthy"),
            "services_total": len(services),
            "checks_passed": sum(1 for v in checks.values() if v.get("ok")),
            "checks_total": sum(1 for v in checks.values() if not v.get("skipped")),
        },
    }

    out = REPO_ROOT / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"wrote {out}")
    for svc, status in sorted(services.items()):
        print(f"  svc {svc:20s} {status}")
    for name, res in checks.items():
        mark = "PASS" if res.get("ok") else ("skip" if res.get("skipped") else "FAIL")
        print(f"  chk {name:20s} {mark} {res.get('elapsed_ms', '')}ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
