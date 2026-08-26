"""Tests for shared.ulid — Crockford base32 ULID generation."""

from __future__ import annotations

import re
import time

from shared.ulid import new_ulid, timestamp_ms

CROCKFORD_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")


def test_ulid_shape_and_alphabet():
    uid = new_ulid()
    assert len(uid) == 26
    assert CROCKFORD_RE.match(uid), f"not a 26-char Crockford base32 ULID: {uid}"


def test_ulid_uniqueness():
    ids = [new_ulid() for _ in range(20_000)]
    assert len(set(ids)) == len(ids)


def test_ulid_monotonic_across_milliseconds():
    """ULIDs minted in later milliseconds sort after earlier ones."""
    a = new_ulid()
    time.sleep(0.003)  # guarantee at least one millisecond passes
    b = new_ulid()
    assert timestamp_ms(b) >= timestamp_ms(a)
    assert b > a  # lexicographic order follows time order across ms boundaries


def test_ulid_same_millisecond_still_unique():
    ids = {new_ulid() for _ in range(1_000)}
    assert len(ids) == 1_000


def test_ulid_timestamp_roundtrip():
    before = int(time.time() * 1000)
    uid = new_ulid()
    after = int(time.time() * 1000)
    ts = timestamp_ms(uid)
    assert before <= ts <= after


def test_ulid_timestamp_decode_is_case_insensitive():
    uid = new_ulid()
    assert timestamp_ms(uid) == timestamp_ms(uid.lower())
