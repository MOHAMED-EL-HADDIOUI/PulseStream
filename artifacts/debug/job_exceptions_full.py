"""Probe: full exceptions + per-vertex status for the failing jobs."""
import sys

import requests

FLINK_REST = "http://localhost:8084"


def get(path: str):
    resp = requests.get(f"{FLINK_REST}{path}", timeout=10)
    resp.raise_for_status()
    return resp.json()


jobs = sys.argv[1:] or [j["jid"] for j in get("/jobs/overview")["jobs"]]
for jid in jobs:
    info = get(f"/jobs/{jid}")
    print("=" * 100)
    print(info.get("name"), jid[:12], "state:", info.get("state"),
          "start:", info.get("start-time"))
    # per-vertex attempt/restart counts
    for v in info.get("vertices", []):
        tasks = v.get("tasks", {})
        print(f"  vertex {v['name'][:60]:60s} status={v['status']:10s} "
              f"restarting={tasks.get('restarting', 0)} failed={tasks.get('failed', 0)}")
    d = get(f"/jobs/{jid}/exceptions")
    root = d.get("root-exception") or "(none)"
    # print the FULL root cause
    print("ROOT EXCEPTION:")
    print(root[:4000])
