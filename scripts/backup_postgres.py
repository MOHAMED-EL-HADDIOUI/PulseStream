"""Postgres backup via docker compose exec pg_dump.

Writes a plain-SQL snapshot to backups/postgres-<ts>.sql.gz under the repo
root. Restore with:

    gunzip -c backups/postgres-<ts>.sql.gz | \
        docker compose -f infra/docker/docker-compose.yml exec -T postgres \
            psql -U pulse -d pulsestream

Usage:
    python scripts/backup_postgres.py
"""

from __future__ import annotations

import argparse
import gzip
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = [
    "docker",
    "compose",
    "-f",
    str(REPO_ROOT / "infra" / "docker" / "docker-compose.yml"),
]
DEFAULT_PROFILE_ARGS = ["--profile", "core"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", default=str(REPO_ROOT / "backups"))
    args = parser.parse_args(argv)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    out_path = out_dir / f"postgres-{stamp}.sql.gz"

    dump = subprocess.run(
        COMPOSE
        + DEFAULT_PROFILE_ARGS
        + ["exec", "-T", "postgres", "pg_dump", "-U", "pulse", "pulsestream"],
        capture_output=True,
        check=False,
    )
    if dump.returncode != 0:
        sys.stderr.write(f"pg_dump failed: {dump.stderr.decode(errors='replace')}\n")
        return 1

    with gzip.open(out_path, "wb") as fh:
        fh.write(dump.stdout)
    size_kb = out_path.stat().st_size // 1024
    print(f"wrote {out_path} ({size_kb} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
