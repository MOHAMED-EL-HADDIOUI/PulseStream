"""Register Avro schemas with the Schema Registry.

Steps (idempotent):
  1. Register v1 schema for every Avro-backed topic subject.
  2. Set BACKWARD compatibility on each subject.
  3. Register Event-v2 under raw.events-value to demonstrate schema evolution.
  4. Print the resulting subject/version map.

The Confluent-compatible endpoint is derived from SCHEMA_REGISTRY_URL_HOST
(Apicurio ccompat: <base>/apis/ccompat/v6).
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings, subject_for_topic  # noqa: E402
from shared.schema_registry import SchemaRegistryClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bootstrap_schemas")

SCHEMA_DIR = REPO_ROOT / "contracts" / "schemas"

# subject -> list of schema files registered in order (later files evolve the subject)
SUBJECT_SCHEMAS: dict[str, list[str]] = {
    "raw.events": ["Event-v1.avsc", "Event-v2.avsc"],  # evolution demo: v1 then BACKWARD v2
    "raw.transactions": ["Transaction-v1.avsc"],
    "raw.logs": ["LogEntry-v1.avsc"],
    "validated.events": ["Event-v2.avsc"],  # validate job emits v2 shape
    "enriched.events": ["EnrichedEvent-v1.avsc"],
    "metrics.realtime": ["WindowMetric-v1.avsc"],
    "alerts.anomalies": ["AnomalyAlert-v1.avsc"],
    "dead-letter.events": ["DeadLetterRecord-v1.avsc"],
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-url", default=None, help="Confluent-compatible base URL")
    args = parser.parse_args()

    settings = get_settings()
    base = args.registry_url or settings.schema_registry_ccompat
    client = SchemaRegistryClient(base)

    for topic, files in SUBJECT_SCHEMAS.items():
        subject = subject_for_topic(topic)
        client.set_compatibility(subject, "BACKWARD")
        for filename in files:
            schema_json = (SCHEMA_DIR / filename).read_text(encoding="utf-8")
            schema_id = client.register_schema(subject, schema_json)
            version = len(client.list_versions(subject))
            log.info(
                "subject=%s file=%s -> id=%s version=%s", subject, filename, schema_id, version
            )

    # Compatibility proof: v3 breaking change (removing required field) must be rejected.
    breaking = (
        (SCHEMA_DIR / "Event-v1.avsc")
        .read_text(encoding="utf-8")
        .replace('"event_id"', '"event_uid"')
    )
    subject = subject_for_topic("raw.events")
    ok = client.test_compatibility(subject, breaking)
    log.info("breaking-change compatibility check (expect False): %s", ok)

    for subject in client.list_subjects():
        log.info("registered subject: %s versions=%s", subject, client.list_versions(subject))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
