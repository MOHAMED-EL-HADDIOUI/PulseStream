"""Probe: root-cause exception for each job via Flink REST /exceptions."""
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
    d = get(f"/jobs/{jid}/exceptions")
    root = d.get("root-exception") or "(none)"
    print("=" * 80)
    print(info.get("name"), jid[:12], "state:", info.get("state"))
    print(root[:1800])
