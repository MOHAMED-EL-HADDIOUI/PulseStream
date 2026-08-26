"""Probe: high/low watermarks per topic partition (which topics have data?)."""

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

admin = AdminClient({"bootstrap.servers": "localhost:9094"})
consumer = Consumer({"bootstrap.servers": "localhost:9094", "group.id": "probe-offsets"})
meta = admin.list_topics(timeout=10)

def hw(topic, part):
    consumer.assign([TopicPartition(topic, part)])
    lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=5)
    return lo, hi

meta = admin.list_topics(timeout=10)

for topic, tmeta in sorted(meta.topics.items()):
    totals = []
    for pid in sorted(tmeta.partitions):
        lo, hi = hw(topic, pid)
        totals.append(hi - lo)
    print(f"{topic:40s} parts={len(tmeta.partitions):2d} msgs={sum(totals)} {totals}")
