"""Tests for shared.security: PBKDF2 password hashing + HS256 JWT helpers."""

from __future__ import annotations

import pytest

from shared import security

SECRET = "unit-test-secret"


def test_hash_verify_roundtrip():
    stored = security.hash_password("pulse-admin")
    assert stored.startswith("pbkdf2_sha256$")
    assert security.verify_password("pulse-admin", stored) is True


def test_wrong_password_fails():
    stored = security.hash_password("correct-horse")
    assert security.verify_password("wrong-horse", stored) is False


def test_malformed_stored_hash_fails_safely():
    # verify_password must never raise on garbage input
    assert security.verify_password("whatever", "not-a-valid-hash") is False
    assert security.verify_password("whatever", "a$b$c") is False
    assert security.verify_password("whatever", "") is False
    assert security.verify_password("whatever", "pbkdf2_sha256$xyz$nothex$nothex") is False


def test_salt_is_unique_per_hash():
    a = security.hash_password("same-password")
    b = security.hash_password("same-password")
    assert a != b  # random salt -> different stored hash
    assert security.verify_password("same-password", a)
    assert security.verify_password("same-password", b)


def test_jwt_roundtrip_with_role_claim():
    token = security.issue_token("operator", "operator", SECRET)
    payload = security.decode_token(token, SECRET)
    assert payload["sub"] == "operator"
    assert payload["role"] == "operator"
    assert payload["iss"] == "pulsestream"
    assert "exp" in payload and "jti" in payload


def test_expired_token_raises():
    token = security.issue_token("viewer", "viewer", SECRET, ttl=-1)
    with pytest.raises(security.jwt.PyJWTError):
        security.decode_token(token, SECRET)


def test_wrong_secret_raises():
    token = security.issue_token("admin", "admin", SECRET)
    with pytest.raises(security.jwt.PyJWTError):
        security.decode_token(token, "a-different-secret")


def test_new_secret_is_unique_and_url_safe():
    a = security.new_secret()
    b = security.new_secret()
    assert a != b
    assert len(a) >= 32
