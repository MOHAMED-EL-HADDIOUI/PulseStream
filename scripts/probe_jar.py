"""One-off probe: exact kafka-clients entries in the shaded jar."""

import zipfile
from pathlib import Path

for name in (
    "flink/target/pulsestream-flink-1.0-shaded.jar",
    "flink/target/pulsestream-flink-1.0.jar",
    "flink/target/original-pulsestream-flink-1.0.jar",
):
    p = Path(name)
    if not p.exists():
        continue
    z = zipfile.ZipFile(p)
    names = z.namelist()
    ors = [n for n in names if "OffsetResetStrategy" in n]
    kafka = [n for n in names if n.startswith("org/apache/kafka/clients/consumer/")]
    print(f"{p.name}: size={p.stat().st_size}")
    print("  OffsetResetStrategy entries:", ors[:5])
    print("  kafka consumer class count:", len(kafka))
    print("  total entries:", len(names))
