"""CLI wrapper around the chaos-engineering scenarios in chaos/scenarios.py.

Usage (Makefile wraps this):

    python chaos/run_chaos.py --list
    python chaos/run_chaos.py --scenario broker_kill
    python chaos/run_chaos.py --scenario dlq_storm --json-out reports/chaos.json

Exit codes: 0 = PASS, 1 = FAIL or PARTIAL, 2 = ABORTED / docker unreachable.

Safety contract lives in chaos/scenarios.py: only stop/start/restart of this
project's compose services, bounded injections, services restored in finally.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from chaos.scenarios import (  # noqa: E402
    SCENARIO_TIMEOUT,
    SCENARIOS,
    VERDICT_ABORTED,
    VERDICT_FAIL,
    VERDICT_PARTIAL,
    VERDICT_PASS,
    ChaosReport,
    daemon_ok,
)

log = logging.getLogger("pulsestream.chaos.run")

EXIT_CODES = {VERDICT_PASS: 0, VERDICT_PARTIAL: 1, VERDICT_FAIL: 1, VERDICT_ABORTED: 2}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--scenario",
        choices=sorted(SCENARIOS),
        help=f"scenario to run (one of: {', '.join(sorted(SCENARIOS))})",
    )
    parser.add_argument("--list", action="store_true", help="list scenarios and exit")
    parser.add_argument(
        "--compose-file",
        default=str(REPO_ROOT / "infra" / "docker" / "docker-compose.yml"),
        help="docker-compose file the scenario operates on",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=SCENARIO_TIMEOUT,
        help=f"hard wall-clock ceiling in seconds (default {SCENARIO_TIMEOUT})",
    )
    parser.add_argument("--json-out", help="write the ChaosReport JSON to this path")
    return parser.parse_args(argv)


def print_report(report: ChaosReport) -> None:
    """Render the step log + verdict as a compact table on stdout."""
    print()
    print(f"=== chaos scenario: {report.scenario} (started {report.started_at}) ===")
    width_action = min(60, max((len(a) for _, a, _ in report.steps), default=10))
    for ts, action, observed in report.steps:
        print(f"  {ts[11:19]}  {action:<{width_action}}  {observed}")
    loss = "YES" if report.data_loss else "none"
    recovery = f"{report.recovery_seconds:.1f}s" if report.recovery_seconds is not None else "n/a"
    print("-" * 72)
    print(f"  verdict: {report.verdict}   data loss: {loss}   recovery: {recovery}")
    print("-" * 72)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)

    if args.list:
        for name, fn in sorted(SCENARIOS.items()):
            first_line = (fn.__doc__ or "").strip().splitlines()[0]
            print(f"  {name:<16} {first_line}")
        return 0

    if not args.scenario:
        log.error("--scenario is required (or use --list)")
        return 2

    if not daemon_ok():
        log.error("docker daemon unreachable -- start Docker Desktop and retry")
        return 2

    compose_file = str(Path(args.compose_file).resolve())
    scenario_fn = SCENARIOS[args.scenario]
    log.info(
        "running scenario %s (timeout %ds, compose %s)", args.scenario, args.timeout, compose_file
    )

    report: ChaosReport
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(scenario_fn, compose_file)
            report = future.result(timeout=args.timeout)
    except concurrent.futures.TimeoutError:
        report = ChaosReport(
            scenario=args.scenario,
            started_at=datetime.now(UTC).isoformat(),
            verdict=VERDICT_ABORTED,
        )
        report.record("timeout", f"scenario exceeded {args.timeout}s wall-clock ceiling")
        pool.shutdown(wait=False, cancel_futures=True)
    except Exception as exc:  # noqa: BLE001 - report, do not traceback-crash the CLI
        report = ChaosReport(
            scenario=args.scenario,
            started_at=datetime.now(UTC).isoformat(),
            verdict=VERDICT_ABORTED,
        )
        report.record("error", str(exc)[:500])

    print_report(report)

    if args.json_out:
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(report.to_json(), encoding="utf-8")
        log.info("report written to %s", out)

    return EXIT_CODES.get(report.verdict, 2)


if __name__ == "__main__":
    raise SystemExit(main())
