"""Minimal Prometheus client (dependency-free exposition format).

Usage:
    from shared.metrics import Counter, Gauge, Histogram, start_http_server

    events_total = Counter("pulse_events_total", "Events produced", ["topic"])
    events_total.labels(topic="raw.events").inc()
    start_http_server(9101)  # serves /metrics

Why not prometheus_client? This keeps every image light and lets the same
code run on host (producers) and in containers (api, quality). The API is a
deliberate subset of the official client.
"""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

_LOCK = threading.Lock()
_METRICS: dict[str, _Metric] = {}


def _escape_label_value(value: str) -> str:
    """Prometheus exposition-format escaping for label values."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _label_key(labels: dict[str, str]) -> str:
    return ",".join(f'{k}="{_escape_label_value(str(v))}"' for k, v in sorted(labels.items()))


class _Metric:
    kind = "untyped"

    def __init__(self, name: str, doc: str, labelnames: tuple[str, ...]) -> None:
        self.name = name
        self.doc = doc
        self.labelnames = labelnames
        self.values: dict[str, float] = {}
        with _LOCK:
            _METRICS[name] = self

    def labels(self, **kwargs: str) -> _Labeled:
        return _Labeled(self, kwargs)

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} {self.doc}", f"# TYPE {self.name} {self.kind}"]
        if not self.values:
            lines.append(f"{self.name} 0")
        for key, value in sorted(self.values.items()):
            suffix = f"{{{key}}}" if key else ""
            lines.append(f"{self.name}{suffix} {value}")
        return lines


class _Labeled:
    def __init__(self, metric: _Metric, labels: dict[str, str]) -> None:
        self._metric = metric
        self._key = _label_key(labels)

    def inc(self, amount: float = 1.0) -> None:
        with _LOCK:
            self._metric.values[self._key] = self._metric.values.get(self._key, 0.0) + amount

    def set(self, value: float) -> None:
        with _LOCK:
            self._metric.values[self._key] = value

    def observe(self, value: float) -> None:
        # Histograms override this.
        self.inc(value)


class Counter(_Metric):
    kind = "counter"


class Gauge(_Metric):
    kind = "gauge"


class Histogram(_Metric):
    kind = "histogram"

    def __init__(
        self,
        name: str,
        doc: str,
        labelnames: tuple[str, ...] = (),
        buckets: tuple[float, ...] = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
    ) -> None:
        super().__init__(name, doc, labelnames)
        self.buckets = buckets
        self._hist: dict[str, dict[str, float]] = {}

    def labels(self, **kwargs: str) -> _HistLabeled:  # type: ignore[override]
        return _HistLabeled(self, kwargs)

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} {self.doc}", f"# TYPE {self.name} histogram"]
        for key, hist in sorted(self._hist.items()):
            prefix = f"{self.name}{{{key}," if key else f"{self.name}{{"
            for b in self.buckets:
                lines.append(f'{prefix}le="{b}"}} {int(hist.get(str(b), 0))}')
            lines.append(f'{prefix}le="+inf"}} {int(hist.get("count", 0))}')
            lines.append(f"{self.name}_sum{('{' + key + '}') if key else ''} {hist.get('sum', 0)}")
            lines.append(
                f"{self.name}_count{('{' + key + '}') if key else ''} {int(hist.get('count', 0))}"
            )
        return lines


class _HistLabeled:
    def __init__(self, metric: Histogram, labels: dict[str, str]) -> None:
        self._metric = metric
        self._key = _label_key(labels)

    def observe(self, value: float) -> None:
        with _LOCK:
            hist = self._metric._hist.setdefault(self._key, {})
            hist["count"] = hist.get("count", 0) + 1
            hist["sum"] = hist.get("sum", 0.0) + value
            for b in self._metric.buckets:
                if value <= b:
                    hist[str(b)] = hist.get(str(b), 0) + 1


def render_all() -> str:
    with _LOCK:
        metrics = list(_METRICS.values())
    return "\n".join(line for m in metrics for line in m.render()) + "\n"


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 - http.server API
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        body = render_all().encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:  # silence request logs
        pass


def start_http_server(port: int) -> None:
    server = HTTPServer(("0.0.0.0", port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="metrics")
    thread.start()
