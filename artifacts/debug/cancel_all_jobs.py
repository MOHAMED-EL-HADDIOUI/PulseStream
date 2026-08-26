"""Cancel all RUNNING/RESTARTING/CREATED Flink jobs and wait until they drain."""
import time

import requests

BASE = "http://localhost:8084"
ACTIVE = {"RUNNING", "RESTARTING", "CREATED", "SCHEDULED", "DEPLOYING"}


def get(path):
    last = None
    for attempt in range(10):
        try:
            resp = requests.get(BASE + path, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:  # JM is busy scheduling restarts; retry
            last = e
            time.sleep(3)
    raise RuntimeError(f"GET {path} failed after retries: {last}")


def patch(path):
    try:
        resp = requests.patch(BASE + path, timeout=15)
        return resp.status_code
    except Exception as e:
        return f"ERR {e}"


jobs = get("/v1/jobs").get("jobs", [])
targets = [j for j in jobs if j.get("status") in ACTIVE]
print(f"jobs: {[(j['id'], j['status']) for j in jobs]}")

for j in targets:
    print(f"cancelling {j['id']} -> {patch('/v1/jobs/' + j['id'] + '?mode=cancel')}")

deadline = time.time() + 90
while time.time() < deadline:
    active = [j for j in get("/v1/jobs").get("jobs", []) if j.get("status") in ACTIVE]
    if not active:
        print("all jobs drained")
        break
    print(f"  still active: {[(j['id'], j['status']) for j in active]}")
    time.sleep(3)
else:
    print("TIMEOUT waiting for jobs to drain")

ov = get("/v1/overview")
print(f"overview: taskmanagers={ov['taskmanagers']} slots-total={ov['slots-total']} "
      f"running={ov['jobs-running']} cancelled={ov['jobs-cancelled']}")
