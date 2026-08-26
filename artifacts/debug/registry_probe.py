"""Probe: schema-registry subjects/schema-ids, and the schema id framed in the
first message of each raw topic (Confluent frame = 0x00 + 4-byte BE id)."""
import struct

import requests
from confluent_kafka import Consumer, TopicPartition

REG = "http://localhost:8085"  # host-mapped schema registry port
KAFKA = "localhost:9094"


def get(path):
    resp = requests.get(f"{REG}{path}", timeout=10)
    resp.raise_for_status()
    return resp.json()


print("--- registry subjects + versions -> schema ids ---")
try:
    subjects = get("/subjects")
except Exception as e:
    print("  registry error:", e)
    subjects = []
for s in subjects:
    try:
        versions = get(f"/subjects/{s}/versions")
        for v in versions:
            sid = get(f"/subjects/{s}/versions/{v}").get("id")
            print(f"  {s:45s} v{v} -> id {sid}")
    except Exception as e:
        print(f"  {s}: {e}")

print("--- global schema ids (no subject) ---")
for sid in range(1, 12):
    try:
        body = get(f"/schemas/ids/{sid}")
        print(f"  id {sid}: subject-hint ok, type={body.get('schemaType')}")
    except Exception as e:
        print(f"  id {sid}: NOT FOUND ({e})")

print("--- framed schema id in first message of each topic ---")
c = Consumer({"bootstrap.servers": KAFKA, "group.id": "probe-frame"})
for topic in ["raw.events", "raw.logs", "raw.transactions",
              "raw.transactions.spark"]:
    try:
        c.assign([TopicPartition(topic, 0, 0)])
        msg = c.poll(timeout=10)
        if msg and msg.value() and len(msg.value()) >= 5 and msg.value()[0] == 0:
            sid = struct.unpack(">I", msg.value()[1:5])[0]
            print(f"  {topic:28s} offset0 value bytes={len(msg.value())} framed schema id={sid}")
        else:
            print(f"  {topic:28s} no/unframed msg: {msg.error() if msg else None}")
    except Exception as e:
        print(f"  {topic}: {e}")
