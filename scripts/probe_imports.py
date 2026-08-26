"""One-off probe: verify host python has every dependency the host-side tools need."""

import importlib
import sys

MODS = (
    "confluent_kafka",
    "requests",
    "psycopg2",
    "yaml",
    "redis",
    "trino",
    "pandas",
    "numpy",
    "sklearn",
    "mlflow",
    "fastapi",
    "uvicorn",
    "avro",
    "prometheus_client",
)  # fixed whitelist: the module names always come from this literal

missing = []
for name in MODS:  # fixed whitelist: names always come from the tuple literal
    try:
        # nosemgrep: python.lang.security.audit.non-literal-import.non-literal-import
        importlib.import_module(name)
    except ImportError as exc:
        missing.append(f"{name}: {exc}")

print(f"python {sys.version.split()[0]}")
if missing:
    print("MISSING:")
    for m in missing:
        print(" -", m)
    sys.exit(1)
print("all runtime imports OK")
