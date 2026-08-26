"""Minimal ULID generator (Crockford base32, 48-bit ms timestamp + 80-bit random).

Kept dependency-free so the shared lib has no hard requirement beyond stdlib.
"""

from __future__ import annotations

import os
import time

_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_DECODE = {c: i for i, c in enumerate(_ALPHABET)}


def _encode(value: int, length: int) -> str:
    chars = []
    for _ in range(length):
        chars.append(_ALPHABET[value & 0x1F])
        value >>= 5
    return "".join(reversed(chars))


def new_ulid() -> str:
    ts = int(time.time() * 1000) & ((1 << 48) - 1)
    rand = int.from_bytes(os.urandom(10), "big")
    return _encode(ts, 10) + _encode(rand, 16)


def timestamp_ms(ulid: str) -> int:
    """Decode the millisecond timestamp embedded in a ULID."""
    value = 0
    for ch in ulid[:10]:
        value = (value << 5) | _DECODE[ch.upper()]
    return value
