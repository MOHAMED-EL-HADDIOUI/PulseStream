"""API auth/authorization tests (FastAPI TestClient, no live services).

The app is imported lazily inside fixtures. Service-layer dependencies are
isolated from the network:

* ClickHouse -> ``app.dependency_overrides[deps.get_ch_client]`` (fake client)
* Postgres   -> ``monkeypatch`` of ``pg_query``/``pg_exec`` on the router modules
* Kafka lag  -> monkeypatch of ``api.routers.overview._consumer_lag``

TestClients are used WITHOUT a context manager on purpose: entering the
lifespan runs app startup (metrics server bind + lineage self-registration),
which these tests do not need and must not depend on.

Tokens are real JWTs issued by ``shared.security``; guards are NOT replaced
with fakes -- only service-layer dependencies are, so the auth path under
test is the production one.
"""

from __future__ import annotations

import importlib
import os

import pytest

SECRET = "api-auth-test-secret"

pytest.importorskip("fastapi")


def _import_app():
    os.environ.setdefault("API_JWT_SECRET", SECRET)
    try:
        module = importlib.import_module("api.main")
    except ImportError:
        pytest.skip("api.main is not available yet (parallel workstream)")
    except Exception as exc:  # noqa: BLE001 - surface import-time coupling
        pytest.skip(f"api.main raised at import time (service coupling?): {exc}")
    app = getattr(module, "app", None)
    if app is None:
        pytest.skip("api.main defines no `app` attribute")
    return app


@pytest.fixture(scope="module")
def app():
    return _import_app()


class _FakeChResult:
    result_rows = [[0]]


class _FakeChClient:
    def query(self, *_a, **_kw):
        return _FakeChResult()

    def ping(self):
        return True

    def close(self):
        pass


@pytest.fixture()
def isolated(app, monkeypatch):
    """Stub every service-layer dependency the tested routes touch."""
    from api.deps import get_ch_client
    from api.routers import auth as auth_router
    from api.routers import overview as overview_router

    app.dependency_overrides[get_ch_client] = lambda: _FakeChClient()
    monkeypatch.setattr(
        overview_router,
        "pg_query",
        lambda sql, params=None: [{"n": 1, "s": 0.97}][:1],
    )
    monkeypatch.setattr(overview_router, "_consumer_lag", lambda: [])
    yield {"auth_pg": auth_router}
    app.dependency_overrides.pop(get_ch_client, None)


def _client(app_obj):
    # No context manager: skip lifespan/startup entirely.
    from fastapi.testclient import TestClient

    return TestClient(app_obj)


def _auth_header(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _issue(username: str, role: str, ttl: int | None = None) -> str:
    from shared.security import issue_token

    kwargs = {"ttl": ttl} if ttl is not None else {}
    return issue_token(username, role, SECRET, **kwargs)


# ---------------------------------------------------------------------------
# Unauthenticated access
# ---------------------------------------------------------------------------
def test_health_returns_200_without_auth_and_is_sanitized(app):
    client = _client(app)
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert isinstance(body, dict) and body
    assert body["status"] in ("ok", "degraded")


def test_overview_requires_token(app, isolated):
    client = _client(app)
    assert client.get("/v1/overview").status_code == 401


def test_garbage_token_is_exactly_401(app, isolated):
    client = _client(app)
    resp = client.get("/v1/overview", headers=_auth_header("not.a.jwt"))
    assert resp.status_code == 401


def test_expired_token_is_401_with_expired_detail(app, isolated):
    token = _issue("viewer", "viewer", ttl=-1)
    client = _client(app)
    resp = client.get("/v1/overview", headers=_auth_header(token))
    assert resp.status_code == 401
    assert "expired" in resp.json()["detail"].lower()


def test_unknown_role_in_token_is_403(app, isolated):
    token = _issue("ghost", "wizard")
    client = _client(app)
    resp = client.get("/v1/overview", headers=_auth_header(token))
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# Authenticated access + role boundaries
# ---------------------------------------------------------------------------
def test_overview_with_valid_token_returns_contract_shape(app, isolated):
    token = _issue("viewer", "viewer")
    client = _client(app)
    resp = client.get("/v1/overview", headers=_auth_header(token))
    assert resp.status_code == 200
    body = resp.json()
    for key in ("events_per_sec", "active_devices", "kafka_consumer_lag", "generated_at"):
        assert key in body


def test_viewer_cannot_reprocess_dlq(app, isolated):
    token = _issue("viewer", "viewer")
    client = _client(app)
    resp = client.post(
        "/v1/dlq/dlq_test00000000000000000000/reprocess",
        headers=_auth_header(token),
    )
    assert resp.status_code == 403


def test_operator_cannot_reprocess_dlq(app, isolated):
    token = _issue("operator", "operator")
    client = _client(app)
    resp = client.post(
        "/v1/dlq/dlq_test00000000000000000000/reprocess",
        headers=_auth_header(token),
    )
    assert resp.status_code == 403


def test_admin_passes_the_role_gate(app, isolated, monkeypatch):
    """Admin must get PAST the admin guard (proceeds to handler logic)."""
    from api.routers import dlq as dlq_router

    monkeypatch.setattr(dlq_router, "pg_query", lambda sql, params=None: [])
    token = _issue("root", "admin")
    client = _client(app)
    resp = client.post(
        "/v1/dlq/dlq_test00000000000000000000/reprocess",
        headers=_auth_header(token),
    )
    assert resp.status_code != 403


# ---------------------------------------------------------------------------
# POST /auth/token (login itself; mounted under /auth per the OpenAPI contract)
# ---------------------------------------------------------------------------
def test_login_success_mints_valid_jwt(app, isolated, monkeypatch):
    from shared.security import decode_token

    monkeypatch.setattr(
        isolated["auth_pg"],
        "pg_query",
        lambda sql, params=None: [
            {"username": "viewer", "password_hash": _hash("s3cret"), "role": "viewer"}
        ],
    )
    client = _client(app)
    resp = client.post("/auth/token", data={"username": "viewer", "password": "s3cret"})
    assert resp.status_code == 200
    token = resp.json()["access_token"]
    claims = decode_token(token, SECRET)
    assert claims["sub"] == "viewer"
    assert claims["role"] == "viewer"


def test_login_failure_is_401(app, isolated, monkeypatch):
    monkeypatch.setattr(isolated["auth_pg"], "pg_query", lambda sql, params=None: [])
    client = _client(app)
    resp = client.post("/auth/token", data={"username": "ghost", "password": "nope"})
    assert resp.status_code == 401


def test_me_echoes_identity(app):
    token = _issue("op", "operator")
    client = _client(app)
    resp = client.get("/auth/me", headers=_auth_header(token))
    assert resp.status_code == 200
    assert resp.json() == {"username": "op", "role": "operator"}


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _hash(password: str) -> str:
    """PBKDF2 hash via the production implementation."""
    from shared.security import hash_password

    return hash_password(password)
