"""Optional OpenTelemetry tracing bootstrap.

The compose stack ships an OTel collector endpoint (OTEL_EXPORTER_OTLP_
ENDPOINT) but nothing used it -- this module closes that gap. Everything is
guarded: when the SDK packages are absent (lightweight local installs) or
the endpoint is unset, instrumentation is a no-op and the API runs exactly
as before.

Usage:
    from shared.telemetry import instrument_fastapi
    instrument_fastapi(app, service_name="pulsestream-api")
"""

from __future__ import annotations

import logging
import os

log = logging.getLogger("pulsestream.telemetry")


def _enabled() -> bool:
    if os.getenv("OTEL_TRACING_ENABLED", "1") != "1":
        return False
    return bool(os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))


def instrument_fastapi(app: object, service_name: str | None = None) -> bool:
    """Attach FastAPI auto-instrumentation + an OTLP span exporter.

    Returns True when tracing was actually wired, False for any skip
    (disabled, no endpoint, packages missing, or setup failure). Never raises.
    """
    if not _enabled():
        return False
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        resource = Resource.create(
            {
                "service.name": service_name
                or str(os.getenv("OTEL_SERVICE_NAME_DEFAULT", "pulsestream")),
            }
        )
        provider = TracerProvider(resource=resource)
        provider.add_span_processor(
            BatchSpanProcessor(OTLPSpanExporter(timeout=5))  # type: ignore[arg-type]
        )
        trace.set_tracer_provider(provider)
        FastAPIInstrumentor.instrument_app(app)  # type: ignore[arg-type]
        log.info("opentelemetry tracing wired to %s", os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
        return True
    except ImportError:
        log.info("otel packages not installed; tracing disabled")
        return False
    except Exception as exc:  # noqa: BLE001 - tracing must never break serving
        log.warning("tracing setup failed; continuing without spans: %s", exc)
        return False
