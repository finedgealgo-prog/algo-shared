"""
nse_market_hours.py
────────────────────
Single, shared implementation of "is it NSE market hours right now" / "what's
today's NSE trading date" — replaces ~7 independently hand-rolled versions of
this same check scattered across market_hours_scheduler.py, algo.scanner/
api.py's _is_nse_market_hours_now, option_chain_backfill.py, etc.

Every one of those existing versions called naked datetime.now() (no tzinfo),
which silently reads the SYSTEM CLOCK's own timezone — IST on a local dev
box, UTC in production — so the exact same code computed a different (wrong,
on at least one of the two machines) market-hours window depending on where
it ran. See project memory "utc-standardization" / "platform-wide UTC
timestamp standardization" plan.

NSE market hours are a genuine India-timezone concept (the exchange opens at
9:15 AM India time, always, everywhere) — so a real IST comparison is
correct here, unlike a stored timestamp. The fix is not "pretend NSE opens
at some UTC hour" but "convert an explicit UTC instant to IST purely for
this comparison, and never store or return the IST value itself."
"""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def is_nse_market_hours(
    now_utc: datetime | None = None,
    open_hhmm: tuple[int, int] = (9, 15),
    close_hhmm: tuple[int, int] = (15, 30),
) -> bool:
    """Weekday + IST wall-clock window check.

    now_utc must be tz-aware UTC if provided (defaults to
    datetime.now(timezone.utc)) — converted to IST internally only for this
    comparison. Callers with their own open/close buffer (e.g. a scheduler
    that boots 5 minutes early / shuts down 5 minutes late) pass their own
    open_hhmm/close_hhmm rather than relying on the NSE-exact default here.
    """
    now_utc = now_utc or datetime.now(timezone.utc)
    now_ist = now_utc.astimezone(IST)
    if now_ist.weekday() >= 5:
        return False
    open_dt = now_ist.replace(hour=open_hhmm[0], minute=open_hhmm[1], second=0, microsecond=0)
    close_dt = now_ist.replace(hour=close_hhmm[0], minute=close_hhmm[1], second=0, microsecond=0)
    return open_dt <= now_ist < close_dt


def nse_trade_date(now_utc: datetime | None = None) -> str:
    """IST calendar date ('YYYY-MM-DD') for NSE trading-day bucketing —
    e.g. a tick handler's trade_date, or which day's stock universe to score
    against. Never store the datetime itself, only this date string."""
    now_utc = now_utc or datetime.now(timezone.utc)
    return now_utc.astimezone(IST).strftime("%Y-%m-%d")
