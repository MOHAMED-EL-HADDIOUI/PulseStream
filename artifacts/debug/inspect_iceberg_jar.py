"""One-off probe: which catalog types does the bundled iceberg-flink-runtime
1.5.2 FlinkCatalogFactory actually support? Scan the class for string
constants and check for a JDBC catalog implementation class."""

import re
import zipfile
from pathlib import Path

jar = Path(__file__).parent / "iceberg-flink-runtime.jar"
z = zipfile.ZipFile(jar)

names = z.namelist()
jdbc_cls = [n for n in names if "jdbc" in n.lower() and n.endswith(".class")]
print("JDBC-related classes:", jdbc_cls[:8])

factory = [n for n in names if n.endswith("FlinkCatalogFactory.class")][0]
data = z.read(factory)
strings = re.findall(rb"[\x20-\x7e]{6,}", data)
keep = [s.decode() for s in strings if any(
    k in s.decode().lower() for k in ("catalog-type", "jdbc", "hadoop", "hive", "rest", "glue", "nessie", "jdbc-catalog")
)]
print("FlinkCatalogFactory string constants (catalog-related):")
for s in keep[:30]:
    print("  ", s)
