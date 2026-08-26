"""Iceberg maintenance: snapshot listing, expiry, rewrite/compaction.

Run modes (used by Airflow weekly_maintenance DAG and manually):
  --list      list snapshots of a table
  --expire    expire snapshots older than --retain-days (default 7)
  --compact   rewrite data files (small-file compaction) via Trino CALL

All operations go through Trino SQL so there is exactly one execution path.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import trino

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from shared.config import get_settings  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("iceberg_maintenance")

TABLES = [
    "iceberg.bronze.raw_events",
    "iceberg.bronze.raw_transactions",
    "iceberg.bronze.raw_logs",
    "iceberg.silver.enriched_events",
    "iceberg.silver.transactions",
    "iceberg.silver.logs",
]


def connect(settings):
    url = settings.trino_url.removeprefix("http://").removeprefix("https://")
    host, _, port = url.partition(":")
    return trino.dbapi.connect(
        host=host, port=int(port or 8080), user=settings.trino_user, catalog="iceberg"
    )


def run(conn, sql: str, fetch: bool = True):
    cur = conn.cursor()
    cur.execute(sql)
    if fetch:
        return cur.fetchall()
    cur.fetchall()
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--expire", action="store_true")
    parser.add_argument("--compact", action="store_true")
    parser.add_argument("--table", help="single table (default: all known tables)")
    parser.add_argument("--retain-days", type=int, default=7)
    args = parser.parse_args()

    if not (args.list or args.expire or args.compact):
        parser.error("choose at least one of --list/--expire/--compact")

    settings = get_settings()
    conn = connect(settings)
    tables = [args.table] if args.table else TABLES

    if args.list:
        for table in tables:
            rows = run(
                conn,
                f"SELECT snapshot_id, committed_at FROM {table}.snapshots "
                "ORDER BY committed_at DESC LIMIT 20",
            )
            log.info("%s: %d snapshots", table, len(rows))
            for row in rows:
                log.info("  %s  %s", row[0], row[1])

    if args.expire:
        for table in tables:
            run(
                conn,
                f"CALL iceberg.system.expire_snapshots('{table.split('.', 1)[1]}', "
                f"retention_threshold => '{args.retain_days}d')",
                fetch=False,
            )
            log.info("expired snapshots older than %dd on %s", args.retain_days, table)

    if args.compact:
        for table in tables:
            run(
                conn,
                f"ALTER TABLE {table} EXECUTE optimize(file_size_threshold => '1MB')",
                fetch=False,
            )
            log.info("compacted %s", table)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
