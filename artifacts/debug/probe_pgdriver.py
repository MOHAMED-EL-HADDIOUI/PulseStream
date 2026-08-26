"""Probe: does the shaded Flink jar contain the Postgres JDBC driver?"""

import zipfile
from pathlib import Path

jar = Path("flink/target/pulsestream-flink-1.0.jar")
names = zipfile.ZipFile(jar).namelist()
pg = [n for n in names if n.startswith("org/postgresql/")]
print("org/postgresql/ class count:", len(pg))
print("Driver.class present:", "org/postgresql/Driver.class" in names)
svc = [n for n in names if n == "META-INF/services/java.sql.Driver"]
print("java.sql.Driver service file:", svc)
