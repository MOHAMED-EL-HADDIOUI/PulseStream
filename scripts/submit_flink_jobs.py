"""Build the Flink jobs jar and submit every job to the Flink session cluster.

Steps:
  1. mvn package (skip with --no-build) -> flink/target/pulsestream-flink-*.jar
  2. Upload jar to the jobmanager via Flink REST (/jars/upload)
  3. Run each job entry class with contract arguments (topics, registry,
     checkpoint dir, lakehouse settings) via /jars/{id}/run

Idempotent: jobs with the same name are cancelled first (Flink 1.18 REST).
"""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
import time
from pathlib import Path

import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("submit_flink_jobs")

FLINK_REST = "http://localhost:8084"
JAR_GLOB = "pulsestream-flink-*.jar"

# (entry class, extra args factory)
JOBS: list[tuple[str, list[str]]] = []


def build_jobs(settings) -> list[tuple[str, list[str]]]:
    common = [
        "--bootstrap",
        "kafka:9092",
        "--registry",
        "http://schema-registry:8080",
        "--checkpoint-dir",
        "file:///opt/flink/checkpoints",
    ]
    postgres = [
        "--postgres-url",
        "jdbc:postgresql://postgres:5432/pulsestream",
        "--postgres-user",
        settings.postgres_user,
        "--postgres-password",
        settings.postgres_password,
    ]
    lakehouse = [
        "--minio-endpoint",
        settings.minio_endpoint,
        "--warehouse",
        "s3://pulse-stream/warehouse",
        "--s3-access-key",
        settings.aws_access_key_id,
        "--s3-secret-key",
        settings.aws_secret_access_key,
    ]
    return [
        ("io.pulsestream.flink.ValidateJob", common),
        ("io.pulsestream.flink.EnrichmentJob", common + postgres),
        ("io.pulsestream.flink.AggregationJob", common),
        ("io.pulsestream.flink.CepJob", common),
        ("io.pulsestream.flink.IcebergSinkJob", common + postgres + lakehouse),
    ]


def wait_for_flink(timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(f"{FLINK_REST}/overview", timeout=3)
            if r.ok:
                log.info("Flink cluster: %s", r.json())
                return
        except requests.RequestException:
            pass
        time.sleep(3)
    raise SystemExit(f"Flink REST not reachable at {FLINK_REST}")


def _post_retry(url: str, *, json=None, files=None, timeout=60, attempts=5):
    """POST with backoff: the jobmanager gets saturated while scheduling
    restarts, and a single 60s read timeout aborts an otherwise-valid run."""
    last = None
    for attempt in range(1, attempts + 1):
        try:
            return requests.post(url, json=json, files=files, timeout=timeout)
        except requests.RequestException as exc:  # JM busy; retry
            last = exc
            log.warning("POST %s failed (attempt %d/%d): %s", url, attempt, attempts, exc)
            time.sleep(5 * attempt)
    raise SystemExit(f"POST {url} failed after {attempts} attempts: {last}")


def upload_jar(jar_path: Path) -> str:
    with jar_path.open("rb") as fh:
        r = _post_retry(f"{FLINK_REST}/jars/upload", files={"jarfile": fh}, timeout=120)
    r.raise_for_status()
    jar_id = r.json()["filename"].rsplit("/", 1)[-1]
    log.info("uploaded %s -> jar id %s", jar_path.name, jar_id)
    return jar_id


def cancel_running(name: str) -> None:
    r = requests.get(f"{FLINK_REST}/jobs", timeout=10)
    if not r.ok:
        return
    cancelled = []
    for job in r.json().get("jobs", []):
        if job.get("name") == name and job.get("status") in ("RUNNING", "RESTARTING"):
            requests.patch(f"{FLINK_REST}/jobs/{job['id']}?mode=cancel", timeout=30)
            cancelled.append(job["id"])
            log.info("cancelled previous run of %s (%s)", name, job["id"])
    # Wait for the cancelled jobs to actually leave the scheduler. cancel is
    # asynchronous; submitting the replacement before the old job has released
    # its slots makes the new job flap with NoResourceAvailableException.
    deadline = time.time() + 60
    while cancelled and time.time() < deadline:
        r = requests.get(f"{FLINK_REST}/jobs", timeout=10)
        active = {
            j["id"]
            for j in r.json().get("jobs", [])
            if j["status"] in ("RUNNING", "RESTARTING", "CREATED", "SCHEDULED", "DEPLOYING")
        }
        cancelled = [c for c in cancelled if c in active]
        if cancelled:
            time.sleep(1)


def run_job(jar_id: str, entry_class: str, args: list[str]) -> str:
    payload = {"entryClass": entry_class, "programArgsList": args, "parallelism": 2}
    r = _post_retry(f"{FLINK_REST}/jars/{jar_id}/run", json=payload, timeout=120)
    if not r.ok:
        raise SystemExit(f"failed to start {entry_class}: {r.status_code} {r.text}")
    job_id = r.json()["jobid"]
    log.info("started %s -> jobid %s", entry_class, job_id)
    return job_id


def wait_until_running(job_id: str, name: str, timeout_s: int = 90) -> None:
    """Poll the job until it reaches RUNNING (or FAIL) so a failed deploy
    surfaces here instead of exiting 0 after a fire-and-forget submit."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(f"{FLINK_REST}/jobs/{job_id}", timeout=5)
            if r.ok:
                status = r.json().get("state")
                if status == "RUNNING":
                    return
                if status in ("FAILED", "CANCELED", "CANCELLING"):
                    raise SystemExit(f"{name} entered state {status} right after submit")
        except requests.RequestException:
            pass
        time.sleep(2)
    log.warning("%s (%s) not RUNNING yet after %ss; continuing", name, job_id, timeout_s)


def cleanup_old_jars(keep_prefix: str = "pulsestream-flink") -> None:
    """Delete previously uploaded jars so the jobmanager does not accumulate
    one jar per submit. The current run's uploads happen after this."""
    try:
        r = requests.get(f"{FLINK_REST}/jars", timeout=10)
        if not r.ok:
            return
        for jar in r.json().get("files", []):
            if jar.get("filename", "").startswith(keep_prefix):
                requests.delete(f"{FLINK_REST}/jars/{jar['id']}", timeout=30)
                log.info("deleted old uploaded jar %s", jar["id"])
    except requests.RequestException as exc:
        log.warning("jar cleanup skipped: %s", exc)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-build", action="store_true", help="skip mvn package")
    parser.add_argument("--only", help="substring filter on entry class names")
    args = parser.parse_args()

    settings = get_settings()

    if not args.no_build:
        log.info("building flink jobs (mvn package)...")
        subprocess.run(
            ["mvn", "-q", "-f", str(REPO_ROOT / "flink" / "pom.xml"), "package"], check=True
        )

    jar = next(iter((REPO_ROOT / "flink" / "target").glob(JAR_GLOB)), None)
    if jar is None:
        raise SystemExit("no jar found in flink/target — build first (drop --no-build)")

    wait_for_flink()
    cleanup_old_jars()
    jar_id = upload_jar(jar)

    started = []
    for entry_class, job_args in build_jobs(settings):
        if args.only and args.only not in entry_class:
            continue
        name = entry_class.rsplit(".", 1)[-1]
        cancel_running(name)
        job_id = run_job(jar_id, entry_class, job_args)
        wait_until_running(job_id, name)
        started.append(job_id)

    log.info("submitted %d jobs: %s", len(started), started)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
