"""Password hashing + JWT helpers (PBKDF2-SHA256, HS256 JWTs).

Used by scripts/seed_registry.py (seeds demo users) and by the API.
No external auth dependency: hashlib + PyJWT.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import time

import jwt

PBKDF2_ITERATIONS = 390_000
TOKEN_TTL_SECONDS = 8 * 3600


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iterations, salt_hex, hash_hex = stored.split("$")
        dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), bytes.fromhex(salt_hex), int(iterations)
        )
        return hmac.compare_digest(dk.hex(), hash_hex)
    except (ValueError, AttributeError):
        return False


def issue_token(username: str, role: str, secret: str, ttl: int = TOKEN_TTL_SECONDS) -> str:
    now = int(time.time())
    payload = {
        "sub": username,
        "role": role,
        "iat": now,
        "exp": now + ttl,
        "iss": "pulsestream",
        "jti": secrets.token_hex(8),
    }
    return jwt.encode(payload, secret, algorithm="HS256")


def decode_token(token: str, secret: str) -> dict:
    """Raises jwt.PyJWTError on invalid/expired tokens."""
    return jwt.decode(token, secret, algorithms=["HS256"], issuer="pulsestream")


def new_secret() -> str:
    return secrets.token_urlsafe(32)


#: Known-insecure sentinel secrets that must never reach production.
_INSECURE_SECRETS = frozenset({"change-me-in-production", "change…tion", ""})
ALLOW_INSECURE_SECRETS_ENV = "PULSESTREAM_ALLOW_INSECURE_SECRETS"


def ensure_production_secret(secret: str) -> None:
    """Fail fast when the JWT secret is a known placeholder.

    Set ``PULSESTREAM_ALLOW_INSECURE_SECRETS=1`` to bypass (local demos only).
    """
    import os

    if secret not in _INSECURE_SECRETS:
        return
    if os.getenv(ALLOW_INSECURE_SECRETS_ENV) == "1":
        import logging

        logging.getLogger("pulsestream.security").warning(
            "%s is set - starting with an insecure JWT secret; never do this in production",
            ALLOW_INSECURE_SECRETS_ENV,
        )
        return
    raise RuntimeError(
        f"API_JWT_SECRET is a known placeholder ({secret!r}); refusing to start. "
        f"Set a real secret in .env or export {ALLOW_INSECURE_SECRETS_ENV}=1 "
        "(local demos only)."
    )
