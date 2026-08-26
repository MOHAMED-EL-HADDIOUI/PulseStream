"""Wait for docker-taskmanager-1 + jobmanager health, then report Flink slots."""
import subprocess
import time

import requests


def health(name):
    out = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Health.Status}}", name],
        capture_output=True, text=True, check=False,
    )
    return out.stdout.strip()


def flink(path):
    resp = requests.get("http://localhost:8084" + path, timeout=8)
    resp.raise_for_status()
    return resp.json()


print("waiting for taskmanager healthy ...", flush=True)
for i in range(30):
    st = health("docker-taskmanager-1")
    print(f"  [{i:02d}] taskmanager={st} jobmanager={health('docker-jobmanager-1')}", flush=True)
    if st == "healthy":
        break
    time.sleep(5)

print("=== Flink overview ===")
try:
    ov = flink("/v1/overview")
    print(f"  taskmanagers={ov.get('taskmanagers')} slots-total={ov.get('slots-total')} "
          f"slots-available={ov.get('slots-available')}")
except Exception as e:
    print(f"  REST unavailable: {e}")
