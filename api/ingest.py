"""REST ingestion source -- small standalone FastAPI app (port 8090).

Run:  uvicorn api.ingest:app --host 0.0.0.0 --port 8090

POST /ingest/event {topic?, event} minimally validates the payload and
publishes it to the matching raw topic (Avro-framed via the Schema Registry),
returning the event id. This is the HTTP front door for ad-hoc / external
producers; the demo traffic generators publish to Kafka directly.
"""

from __future__ import annotations

import logging
import time
from typing import Any

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from api.deps import require_role
from shared.config import get_settings, subject_for_topic
from shared.kafka_io import EventProducer
from shared.metrics import Counter, start_http_server
from shared.schema_registry import SchemaRegistryClient
from shared.security import ensure_production_secret
from shared.ulid import new_ulid

log = logging.getLogger("pulsestream.ingest")

INGEST_METRICS_PORT = 9105
INGEST_EVENTS = Counter("pulse_ingest_events_total", "Events accepted via REST ingest", ("topic",))

# topic -> (key field, id field, id prefix)
TOPIC_SPECS: dict[str, tuple[str, str, str]] = {
    "raw.events": ("device_id", "event_id", "evt_"),
    "raw.transactions": ("customer_id", "transaction_id", "txn_"),
    "raw.logs": ("service", "log_id", "log_"),
}

app = FastAPI(title="PulseStream Ingest", version="1.0.0")
ensure_production_secret(get_settings().api_jwt_secret)

# OTel tracing (no-op unless OTEL_EXPORTER_OTLP_ENDPOINT is set + SDK present).
from shared.telemetry import instrument_fastapi  # noqa: E402

instrument_fastapi(app, service_name="pulsestream-ingest")

_producer: EventProducer | None = None
_bound_subjects: set[str] = set()


def _get_producer() -> EventProducer:
    """Lazily build one producer and bind the latest schema per subject."""
    global _producer
    if _producer is None:
        settings = get_settings()
        registry = SchemaRegistryClient(settings.schema_registry_ccompat)
        _producer = EventProducer(
            settings.kafka_bootstrap, registry, client_id="pulsestream-ingest"
        )
        for topic in TOPIC_SPECS:
            subject = subject_for_topic(topic)
            try:
                latest = registry.get_latest(subject)
                _producer.bind_subject(subject, latest.schema, latest.schema_id)
                _bound_subjects.add(subject)
            except Exception as exc:  # noqa: BLE001
                log.warning("could not bind subject %s yet: %s", subject, exc)
    return _producer


class IngestRequest(BaseModel):
    topic: str = Field("raw.events", description="target raw topic")
    event: dict[str, Any] = Field(..., description="event payload")


class IngestResponse(BaseModel):
    event_id: str
    topic: str
    key: str | None = None


class IngestHealth(BaseModel):
    status: str
    subjects_bound: list[str]


@app.post(
    "/ingest/event",
    response_model=IngestResponse,
    # The ingest front door writes to production topics: operator role required.
    dependencies=[Depends(require_role("operator"))],
)
def ingest_event(request: IngestRequest) -> IngestResponse:
    """Validate minimally and publish one event to a raw topic."""
    if request.topic not in TOPIC_SPECS:
        raise HTTPException(
            status_code=422,
            detail=f"topic must be one of {sorted(TOPIC_SPECS)}",
        )
    if not isinstance(request.event, dict) or not request.event:
        raise HTTPException(status_code=422, detail="event must be a non-empty object")

    key_field, id_field, id_prefix = TOPIC_SPECS[request.topic]
    key = request.event.get(key_field)
    if not key:
        raise HTTPException(
            status_code=422, detail=f"event is missing required field '{key_field}'"
        )
    if request.topic == "raw.events" and not request.event.get("event_type"):
        raise HTTPException(status_code=422, detail="event is missing 'event_type'")

    event = dict(request.event)
    event_id = str(event.get(id_field) or f"{id_prefix}{new_ulid()}")
    event[id_field] = event_id
    event.setdefault("timestamp", int(time.time() * 1000))

    subject = subject_for_topic(request.topic)
    producer = _get_producer()
    if subject not in _bound_subjects:
        settings = get_settings()
        try:
            registry = SchemaRegistryClient(settings.schema_registry_ccompat)
            latest = registry.get_latest(subject)
            producer.bind_subject(subject, latest.schema, latest.schema_id)
            _bound_subjects.add(subject)
        except Exception as exc:  # noqa: BLE001
            log.error("schema for %s unavailable: %s", subject, exc)
            raise HTTPException(
                status_code=503,
                detail=f"schema for {subject} unavailable ({type(exc).__name__})",
            ) from exc
    try:
        producer.send_avro(request.topic, subject, event, key=str(key))
        producer.flush()
        if producer.errors:
            raise RuntimeError("; ".join(producer.errors))
    except Exception as exc:  # noqa: BLE001
        log.error("publish failed topic=%s: %s", request.topic, exc)
        raise HTTPException(status_code=502, detail="publish failed (see server logs)") from exc
    INGEST_EVENTS.labels(topic=request.topic).inc()
    return IngestResponse(event_id=event_id, topic=request.topic, key=str(key))


@app.get("/health", response_model=IngestHealth)
def health() -> IngestHealth:
    _get_producer()
    return IngestHealth(status="ok", subjects_bound=sorted(_bound_subjects))


@app.on_event("startup")
def _on_startup() -> None:
    try:
        start_http_server(INGEST_METRICS_PORT)
        log.info("prometheus metrics on :%d/metrics", INGEST_METRICS_PORT)
    except OSError as exc:
        log.warning("metrics server not started: %s", exc)
