"""One-shot data-quality suite CLI.

Runs every built-in check (or a --dataset subset), writes each result to
PostgreSQL ``quality_results``, recomputes ``quality_scores`` per dataset,
prints a table and exits nonzero on failure when --strict is set.

Usage:
    python -m quality.run_suite                 # all checks
    python -m quality.run_suite --strict        # exit 1 on any failed check
    python -m quality.run_suite --dataset iceberg:silver.enriched_events
    python -m quality.run_suite --trino-url http://localhost:8083
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import uuid

from quality.checks import (
    BUILTIN_CHECKS,
    Check,
    CheckContext,
    CheckResult,
    run_check,
)
from shared import db
from shared.config import get_settings

log = logging.getLogger("pulsestream.quality.run_suite")


def score_results(results: list[CheckResult]) -> float:
    """Weighted score: passed=1, warning=0.5, failed=0 (contract: warning=0.5)."""
    if not results:
        return 1.0
    weights = {"passed": 1.0, "warning": 0.5, "failed": 0.0}
    return sum(weights.get(r.status, 0.0) for r in results) / len(results)


def persist_results(run_id: str, outcomes: list[tuple[Check, CheckResult]]) -> None:
    """Write every result to quality_results and recompute quality_scores."""
    db.executemany(
        """
        INSERT INTO quality_results
            (run_id, dataset, check_name, status, metric, threshold, details)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id, dataset, check_name) DO NOTHING
        """,
        [
            (
                run_id,
                check.dataset,
                check.name,
                result.status,
                result.metric,
                result.threshold,
                json.dumps(result.details, default=str),
            )
            for check, result in outcomes
        ],
    )

    by_dataset: dict[str, list[CheckResult]] = {}
    for check, result in outcomes:
        by_dataset.setdefault(check.dataset, []).append(result)

    db.executemany(
        """
        INSERT INTO quality_scores (dataset, score, checks_total, checks_passed)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (dataset)
        DO UPDATE SET score = EXCLUDED.score,
                      checks_total = EXCLUDED.checks_total,
                      checks_passed = EXCLUDED.checks_passed,
                      updated_at = now()
        """,
        [
            (
                dataset,
                round(score_results(results), 4),
                len(results),
                sum(1 for r in results if r.status == "passed"),
            )
            for dataset, results in sorted(by_dataset.items())
        ],
    )


def print_table(outcomes: list[tuple[Check, CheckResult]]) -> None:
    """Render the suite results as a plain-text table on stdout."""
    header = f"{'STATUS':<8} {'CHECK':<26} {'DATASET':<34} {'METRIC':>14} {'THRESHOLD':>12}"
    print()
    print(f"Quality suite run: {len(outcomes)} checks")
    print(header)
    print("-" * len(header))
    for check, result in outcomes:
        metric = f"{result.metric:.6g}" if result.metric is not None else "-"
        threshold = f"{result.threshold:.6g}" if result.threshold is not None else "-"
        print(
            f"{result.status:<8} {check.name:<26} {check.dataset:<34} {metric:>14} {threshold:>12}"
        )

    print()
    by_dataset: dict[str, list[CheckResult]] = {}
    for check, result in outcomes:
        by_dataset.setdefault(check.dataset, []).append(result)
    for dataset, results in sorted(by_dataset.items()):
        print(f"score[{dataset}] = {score_results(results):.4f}")


def run_suite(
    dataset_filter: str | None = None,
    trino_url: str | None = None,
) -> list[tuple[Check, CheckResult]]:
    """Execute the (filtered) built-in catalog and return (check, result)."""
    settings = get_settings()
    selected = [
        (name, check, evaluator)
        for name, (check, evaluator) in BUILTIN_CHECKS.items()
        if dataset_filter is None or check.dataset == dataset_filter
    ]
    if not selected:
        log.warning("no checks match dataset filter %r", dataset_filter)
        return []

    ctx = CheckContext(
        trino_url=trino_url or settings.trino_url,
        trino_user=settings.trino_user,
        kafka_bootstrap=settings.kafka_bootstrap,
    )
    outcomes: list[tuple[Check, CheckResult]] = []
    try:
        for _name, check, evaluator in selected:
            outcomes.append((check, run_check(check, evaluator, ctx)))
    finally:
        ctx.close()
    return outcomes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m quality.run_suite",
        description="Run the PulseStream data-quality suite (Iceberg + Kafka checks).",
    )
    parser.add_argument(
        "--dataset",
        help="only run checks for this dataset, e.g. iceberg:silver.enriched_events",
    )
    parser.add_argument(
        "--trino-url",
        help="override settings.trino_url (e.g. http://localhost:8083)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="exit with a nonzero code if any check failed",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    run_id = str(uuid.uuid4())
    try:
        outcomes = run_suite(dataset_filter=args.dataset, trino_url=args.trino_url)
    except Exception as exc:  # noqa: BLE001 - clear message, no stack-trace wall
        print(f"quality suite aborted: {exc}", file=sys.stderr)
        return 2

    if not outcomes:
        print("no checks were executed (empty dataset filter?)")
        return 1 if args.strict else 0

    try:
        persist_results(run_id, outcomes)
        print(f"results persisted (run_id={run_id})")
    except Exception as exc:  # noqa: BLE001 - still show the table
        print(f"warning: could not persist results: {exc}", file=sys.stderr)

    print_table(outcomes)

    failed = [c.name for c, r in outcomes if r.status == "failed"]
    if failed and args.strict:
        print(f"FAILED checks: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
