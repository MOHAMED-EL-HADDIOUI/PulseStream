"""Long-running data-quality service.

Re-runs the suite every ``QUALITY_INTERVAL_SEC`` seconds (default 300),
persists results like the one-shot CLI and exposes Prometheus metrics on
port 9103 (contract section 13):

    pulse_quality_score{dataset}     gauge, 0..1 weighted score per dataset
    pulse_quality_checks_total{status}  counter of observed check outcomes

Started by compose via ``python -m quality.service``.
"""

from __future__ import annotations

import logging
import os
import signal
import threading
import uuid

from quality.checks import BUILTIN_CHECKS, CheckContext, CheckResult, run_check
from quality.run_suite import persist_results, score_results
from shared.config import get_settings
from shared.metrics import Counter, Gauge, start_http_server

log = logging.getLogger("pulsestream.quality.service")

METRICS_PORT = 9103
DEFAULT_INTERVAL_SEC = 300

quality_score = Gauge(
    "pulse_quality_score", "Weighted data-quality score per dataset (0..1)", ("dataset",)
)
checks_total = Counter(
    "pulse_quality_checks_total", "Quality check outcomes by status", ("status",)
)


class QualityService:
    """Loop driver: runs the full catalog on an interval with graceful stop."""

    def __init__(self, interval_sec: int) -> None:
        self.interval_sec = interval_sec
        self._stop = threading.Event()

    # -- lifecycle ---------------------------------------------------------
    def stop(self) -> None:
        self._stop.set()

    def wait(self, timeout: float) -> bool:
        """Return True when the stop event fired during the wait."""
        return self._stop.wait(timeout)

    # -- work --------------------------------------------------------------
    def run_once(self) -> None:
        settings = get_settings()
        run_id = str(uuid.uuid4())
        ctx = CheckContext(
            trino_url=settings.trino_url,
            trino_user=settings.trino_user,
            kafka_bootstrap=settings.kafka_bootstrap,
        )
        outcomes = []
        try:
            for _name, (check, evaluator) in BUILTIN_CHECKS.items():
                result = run_check(check, evaluator, ctx)
                outcomes.append((check, result))
                checks_total.labels(status=result.status).inc()
        finally:
            ctx.close()

        if not outcomes:
            log.warning("no check outcomes collected")
            return

        try:
            persist_results(run_id, outcomes)
        except Exception as exc:  # noqa: BLE001 - metrics still update
            log.warning("could not persist results (run_id=%s): %s", run_id, exc)

        by_dataset: dict[str, list[CheckResult]] = {}
        for check, result in outcomes:
            by_dataset.setdefault(check.dataset, []).append(result)
        for dataset, results in by_dataset.items():
            score = score_results(results)
            quality_score.labels(dataset=dataset).set(score)
            log.info(
                "run=%s dataset=%s score=%.4f (%d checks)",
                run_id,
                dataset,
                score,
                len(results),
            )

    def run_forever(self) -> None:
        log.info(
            "quality service starting (interval=%ss, metrics on :%s)",
            self.interval_sec,
            METRICS_PORT,
        )
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as exc:  # noqa: BLE001 - keep the loop alive
                log.error("suite run aborted: %s", exc)
            if self.wait(self.interval_sec):
                break
        log.info("quality service stopped")


def _interval_sec() -> int:
    try:
        return max(10, int(os.getenv("QUALITY_INTERVAL_SEC", str(DEFAULT_INTERVAL_SEC))))
    except ValueError:
        return DEFAULT_INTERVAL_SEC


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    service = QualityService(_interval_sec())

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("signal %s received - shutting down", signum)
        service.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        start_http_server(METRICS_PORT)
    except OSError as exc:
        log.warning("could not bind metrics port %s: %s", METRICS_PORT, exc)

    service.run_forever()


if __name__ == "__main__":
    main()
