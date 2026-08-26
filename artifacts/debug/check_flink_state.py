"""Check Flink job states + exceptions + feature-store/TM container health."""
import subprocess

import requests

BASE = "http://localhost:8084"


def get(path, timeout=20):
    resp = requests.get(BASE + path, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


ov = get("/v1/overview")
print(f"overview: {ov}")

jobs = get("/jobs/overview").get("jobs", [])
print(f"jobs ({len(jobs)}):")
for j in jobs:
    print(f"  {j['jid'][:12]} {j['state']:10s} start={j.get('start-time', 0)}")

for j in jobs:
    if j["state"] not in ("RUNNING",):
        try:
            exc = get(f"/jobs/{j['jid']}/exceptions")
            root = exc.get("root-exception", "")
            print(f"\n  !! {j['jid'][:12]} root exception: {root[:400]}")
        except Exception as e:
            print(f"\n  !! {j['jid'][:12]} exceptions fetch failed: {e}")

# container health via docker ps (subprocess, short timeout)
try:
    out = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}} | {{.Status}}"],
        capture_output=True, text=True, timeout=25,
    ).stdout
    for line in out.splitlines():
        if any(k in line for k in ("feature-store", "taskmanager", "jobmanager", "trino")):
            print(f"  {line}")
except Exception as e:
    print(f"docker ps failed: {e}")
