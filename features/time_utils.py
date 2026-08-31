"""
Common UTC timestamp helper for DB writes.

All timestamps inserted/updated into any DB across the platform must be
explicit UTC, never a naked/local-TZ value. Use these helpers instead of
formatting datetime.now()/time.time() ad-hoc at each call site.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone


def epoch_to_utc_iso(epoch_seconds: float) -> str:
    """
    Convert an epoch-seconds timestamp (e.g. from time.time(), which carries
    no tzinfo) into a UTC ISO-8601 string: '2026-08-31T03:56:30.000Z'.

    epoch seconds are always UTC-based by definition — passing tz=utc here
    just attaches the correct label instead of letting fromtimestamp() fall
    back to the system's local timezone.
    """
    dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def utc_now_iso() -> str:
    """Current time as a UTC ISO-8601 string: '2026-08-31T03:56:30.000Z'."""
    return epoch_to_utc_iso(time.time())


def to_utc_iso(value):
    """
    Normalize a timestamp value into a UTC ISO-8601 string
    ('2026-08-31T03:56:30.000Z') at the point it's written into a DB
    insert/update payload — call this on the value going into the dict,
    not on the source variable itself (e.g. now_ts/ctx.now_ts are also used
    elsewhere for HH:MM-slicing based time comparisons and must keep their
    existing format there).

    Accepts epoch seconds (int/float), a datetime (naive treated as UTC,
    per this codebase's system-UTC convention), or an ISO-ish string (same
    naive-means-UTC treatment). Anything else, or a string that doesn't
    parse as a timestamp, is returned unchanged.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(value, tz=timezone.utc)
    elif isinstance(value, datetime):
        dt = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return value
        if text.endswith('Z'):
            text = text[:-1] + '+00:00'
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return value
        dt = parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    else:
        return value
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"
