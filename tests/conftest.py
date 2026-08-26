"""Shared pytest fixtures for PulseStream.

* Guarantees the repo root is on ``sys.path`` so ``shared``, ``api``,
  ``quality`` and ``models`` import exactly like production, regardless of
  install state.
* ``fake_registry``: a real in-process HTTP server implementing the
  Confluent-compatible endpoints used by ``shared.schema_registry``, including
  a naive JSON-schema compatibility check (a new schema is incompatible if it
  renamed or removed a top-level field of the latest registered schema).

No fixture opens a network connection except ``fake_registry``, which binds
127.0.0.1 on an ephemeral port.
"""

from __future__ import annotations

import json
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


# ---------------------------------------------------------------------------
# Repo-level fixtures
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture()
def settings():
    from shared.config import Settings

    return Settings()


# ---------------------------------------------------------------------------
# Confluent-compatible fake Schema Registry
# ---------------------------------------------------------------------------
def _json_fields(schema_str: str) -> dict[str, object]:
    """Top-level fields of a parsed JSON record schema, keyed by name."""
    try:
        schema = json.loads(schema_str)
    except json.JSONDecodeError:
        return {}
    fields = schema.get("fields") if isinstance(schema, dict) else None
    if not isinstance(fields, list):
        return {}
    out: dict[str, object] = {}
    for f in fields:
        if isinstance(f, dict) and isinstance(f.get("name"), str):
            out[f["name"]] = f
    return out


def is_backward_compatible(latest_schema_str: str, candidate_schema_str: str) -> bool:
    """Naive BACKWARD check: reject when a top-level field of the latest
    schema was renamed or removed in the candidate (every old field name must
    still exist). Adding fields is always allowed. This mirrors the
    platform's evolution rules: add nullable fields with defaults, never
    rename or retype.
    """
    latest = _json_fields(latest_schema_str)
    candidate = _json_fields(candidate_schema_str)
    return all(name in candidate for name in latest)


class _FakeRegistryState:
    """In-memory registry storage shared by all handler threads."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.next_id = 1
        # subject -> ordered list of schema strings (index + 1 = version)
        self.subjects: dict[str, list[str]] = {}
        self.schemas_by_id: dict[int, str] = {}
        # (subject, version) -> schema id
        self.id_index: dict[tuple[str, int], int] = {}
        self.configs: dict[str, str] = {}

    def version_id(self, subject: str, version: int) -> int:
        return self.id_index[(subject, version)]


class _FakeRegistryHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    state: _FakeRegistryState

    # -- plumbing ----------------------------------------------------------
    def log_message(self, *args: object) -> None:  # silence request logs
        pass

    def _send(self, status: int, body: object) -> None:
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _send_error(self, code: int, message: str) -> None:
        # Confluent-style API error codes (40401, 42201, ...) ride on the
        # matching HTTP status class; http.server rejects statuses > 999.
        http_status = code if 100 <= code < 600 else code // 100
        self._send(http_status, {"error_code": code, "message": message})

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        if not raw:
            return {}
        try:
            parsed = json.loads(raw.decode())
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}

    @staticmethod
    def _match(parts: list[str], pattern: tuple[str, ...]) -> dict | None:
        """Match a path against a pattern; ``{name}`` segments are captured."""
        if len(parts) != len(pattern):
            return None
        params: dict[str, str] = {}
        for actual, expected in zip(parts, pattern, strict=True):
            if expected.startswith("{") and expected.endswith("}"):
                params[expected[1:-1]] = actual
            elif actual != expected:
                return None
        return params

    # -- verbs -------------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        parts = [p for p in self.path.split("?")[0].split("/") if p]

        if self._match(parts, ("subjects",)) is not None:
            with self.state.lock:
                subjects = sorted(self.state.subjects)
            return self._send(200, subjects)

        params = self._match(parts, ("subjects", "{subject}", "versions", "latest"))
        if params is not None:
            with self.state.lock:
                versions = self.state.subjects.get(params["subject"], [])
                if not versions:
                    return self._send_error(40401, "Subject not found")
                version = len(versions)
                schema_id = self.state.version_id(params["subject"], version)
                schema_str = versions[-1]
            return self._send(
                200,
                {
                    "subject": params["subject"],
                    "version": version,
                    "id": schema_id,
                    "schema": schema_str,
                },
            )

        params = self._match(parts, ("subjects", "{subject}", "versions", "{version}"))
        if params is not None:
            subject, version_raw = params["subject"], params["version"]
            try:
                requested = int(version_raw)
            except ValueError:
                return self._send_error(42202, "Invalid version")
            with self.state.lock:
                versions = self.state.subjects.get(subject)
                if not versions:
                    return self._send_error(40401, "Subject not found")
                if not 1 <= requested <= len(versions):
                    return self._send_error(40402, "Version not found")
                schema_id = self.state.version_id(subject, requested)
                schema_str = versions[requested - 1]
            return self._send(
                200,
                {
                    "subject": subject,
                    "version": requested,
                    "id": schema_id,
                    "schema": schema_str,
                },
            )

        params = self._match(parts, ("subjects", "{subject}", "versions"))
        if params is not None:
            with self.state.lock:
                versions = self.state.subjects.get(params["subject"])
            if versions is None:
                return self._send_error(40401, "Subject not found")
            return self._send(200, list(range(1, len(versions) + 1)))

        params = self._match(parts, ("schemas", "ids", "{id}"))
        if params is not None:
            try:
                schema_id = int(params["id"])
            except ValueError:
                return self._send_error(40403, "Schema not found")
            with self.state.lock:
                schema_str = self.state.schemas_by_id.get(schema_id)
            if schema_str is None:
                return self._send_error(40403, "Schema not found")
            return self._send(200, {"schema": schema_str})

        return self._send_error(404, "Not found")

    def do_POST(self) -> None:  # noqa: N802
        parts = [p for p in self.path.split("?")[0].split("/") if p]
        body = self._read_body()

        params = self._match(parts, ("subjects", "{subject}", "versions"))
        if params is not None:
            schema_str = body.get("schema")
            if not isinstance(schema_str, str) or not schema_str:
                return self._send_error(42201, "Invalid schema")
            subject = params["subject"]
            with self.state.lock:
                versions = self.state.subjects.setdefault(subject, [])
                # idempotent: identical schema already registered -> same id
                for version, existing in enumerate(versions, start=1):
                    if existing == schema_str:
                        return self._send(200, {"id": self.state.version_id(subject, version)})
                versions.append(schema_str)
                schema_id = self.state.next_id
                self.state.next_id += 1
                self.state.schemas_by_id[schema_id] = schema_str
                self.state.id_index[(subject, len(versions))] = schema_id
            return self._send(200, {"id": schema_id})

        params = self._match(
            parts, ("compatibility", "subjects", "{subject}", "versions", "latest")
        )
        if params is not None:
            schema_str = body.get("schema")
            if not isinstance(schema_str, str) or not schema_str:
                return self._send_error(42201, "Invalid schema")
            with self.state.lock:
                versions = self.state.subjects.get(params["subject"])
                if not versions:
                    return self._send_error(40401, "Subject not found")
                latest = versions[-1]
            ok = is_backward_compatible(latest, schema_str)
            return self._send(200, {"is_compatible": ok})

        return self._send_error(404, "Not found")

    def do_PUT(self) -> None:  # noqa: N802
        parts = [p for p in self.path.split("?")[0].split("/") if p]

        params = self._match(parts, ("config", "{subject}"))
        if params is not None:
            level = self._read_body().get("compatibility")
            if not isinstance(level, str):
                return self._send_error(422, "Invalid compatibility level")
            level = level.upper()
            with self.state.lock:
                self.state.configs[params["subject"]] = level
            return self._send(200, {"compatibility": level})

        return self._send_error(404, "Not found")


class _FakeRegistryServer:
    def __init__(self) -> None:
        self.state = _FakeRegistryState()
        handler = type("Handler", (_FakeRegistryHandler,), {"state": self.state})
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, name="fake-registry", daemon=True
        )
        self.thread.start()

    @property
    def base_url(self) -> str:
        host, port = self.httpd.server_address[:2]
        return f"http://{host}:{port}"

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=5)


@pytest.fixture()
def fake_registry() -> Iterator[str]:
    """Yield the base URL of an in-process Confluent-compatible registry."""
    server = _FakeRegistryServer()
    try:
        yield server.base_url
    finally:
        server.stop()
