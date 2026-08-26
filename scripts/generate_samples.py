"""Generate deterministic sample CSV corpora for batch backfill + benchmarks.

Outputs (git-ignored):
    data/samples/transactions.csv   30 days of transaction history
    data/samples/events.csv         30 days of sensor readings

Deterministic (seed=7) so benchmark baselines are reproducible.
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("generate_samples")

REPO_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = REPO_ROOT / "data" / "samples"

REGIONS = ["CASA-01", "CASA-02", "RBAT-01", "TNGR-01", "AGDR-01"]
COUNTRIES = ["MA", "FR", "ES", "DE", "US", "AE", "BR", "IN"]
PAYMENTS = ["card", "wallet", "bank_transfer", "cash_on_delivery"]
SERVICES = ["auth", "api", "payment", "gateway", "worker"]


def gen_transactions(path: Path, days: int, per_day: int, rng: random.Random) -> None:
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "transaction_id",
                "customer_id",
                "amount",
                "currency",
                "status",
                "payment_method",
                "country",
                "timestamp",
            ]
        )
        for day in range(days):
            day_start = end - timedelta(days=days - day)
            for i in range(per_day):
                ts = day_start + timedelta(seconds=rng.randint(0, 86_399))
                status = rng.choices(["completed", "failed", "created"], weights=[88, 7, 5])[0]
                writer.writerow(
                    [
                        f"txn_hist_{day:02d}_{i:06d}",
                        f"cust_{rng.randint(1, 5000):05d}",
                        round(rng.lognormvariate(3.5, 1.1), 2),
                        "USD",
                        status,
                        rng.choice(PAYMENTS),
                        rng.choice(COUNTRIES),
                        int(ts.timestamp() * 1000),
                    ]
                )


def gen_events(path: Path, days: int, per_day: int, device_count: int, rng: random.Random) -> None:
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "event_id",
                "event_type",
                "device_id",
                "timestamp",
                "temperature",
                "humidity",
                "vibration",
                "pressure",
                "status",
            ]
        )
        for day in range(days):
            day_start = end - timedelta(days=days - day)
            for i in range(per_day):
                ts = day_start + timedelta(seconds=rng.randint(0, 86_399))
                device = f"device_{rng.randint(1, device_count):04d}"
                if rng.random() < 0.08:  # device_status event
                    writer.writerow(
                        [
                            f"evt_hist_{day:02d}_{i:06d}",
                            "device_status",
                            device,
                            int(ts.timestamp() * 1000),
                            "",
                            "",
                            "",
                            "",
                            rng.choices(["ok", "warning", "error"], weights=[80, 15, 5])[0],
                        ]
                    )
                else:
                    writer.writerow(
                        [
                            f"evt_hist_{day:02d}_{i:06d}",
                            "sensor_reading",
                            device,
                            int(ts.timestamp() * 1000),
                            round(rng.gauss(45, 12), 2),
                            round(rng.gauss(55, 15), 2),
                            round(abs(rng.gauss(4, 2)), 2),
                            round(rng.gauss(101, 3), 2),
                            "",
                        ]
                    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--transactions-per-day", type=int, default=3000)
    parser.add_argument("--events-per-day", type=int, default=6000)
    parser.add_argument("--devices", type=int, default=500)
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rng = random.Random(7)

    gen_transactions(OUT_DIR / "transactions.csv", args.days, args.transactions_per_day, rng)
    log.info("wrote %s", OUT_DIR / "transactions.csv")
    gen_events(OUT_DIR / "events.csv", args.days, args.events_per_day, args.devices, rng)
    log.info("wrote %s", OUT_DIR / "events.csv")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
