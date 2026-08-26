"""Create Kafka topics from contracts/topics.yaml (idempotent)."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings  # noqa: E402
from shared.kafka_io import ensure_topics, wait_for_kafka  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bootstrap_topics")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers", default=None, help="override KAFKA_BOOTSTRAP_SERVERS"
    )
    args = parser.parse_args()

    settings = get_settings()
    bootstrap = args.bootstrap_servers or settings.kafka_bootstrap
    contracts = yaml.safe_load(
        (REPO_ROOT / "contracts" / "topics.yaml").read_text(encoding="utf-8")
    )

    defaults = contracts.get("defaults", {})
    topics = [
        {
            "name": t["name"],
            "partitions": t.get("partitions", 3),
            "replication_factor": t.get(
                "replication_factor", defaults.get("replication_factor", 1)
            ),
            "config": t.get("config", {}),
        }
        for t in contracts["topics"]
    ]

    log.info("waiting for Kafka at %s ...", bootstrap)
    wait_for_kafka(bootstrap)
    ensure_topics(bootstrap, topics)
    log.info("done: %d topics ensured", len(topics))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
