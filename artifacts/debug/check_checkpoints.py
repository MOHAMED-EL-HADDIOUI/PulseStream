"""Probe: checkpoint status for the IcebergSinkJob (and any other job id passed)."""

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
    d = get(f"/jobs/{jid}/checkpoints")
    c = d.get("counts", {})
    hist = d.get("history", [])
    latest = [(h["id"], h["status"], h.get("state_size")) for h in hist[:3]]
    print(info.get("name"), jid[:12], "counts:", c, "latest:", latest)
