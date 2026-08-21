"""
broker_order_rate_limits.py
────────────────────────────
Per-broker order-placement rate limit, read by every async order-placement
module (async_dhan_order.py today; any future async_<broker>_order.py).
Centralized here so a broker switch — or Dhan/Kite eventually publishing a
real documented order-placement limit — is a one-line edit in this file,
not a code change scattered across every call site.

Why every value defaults to None (no artificial client-side throttle):
no order-placement rate limit is documented anywhere in this codebase or
either broker's public API docs — the only documented Dhan limit is on the
MARKET-DATA quote endpoint (~1 req/sec, see broker_gateway.py's
_DHAN_QUOTE_MIN_INTERVAL), a completely different endpoint from order
placement. Guessing a number here would either under-protect (still get
429'd once the real limit is hit) or over-throttle (add pure latency for a
limit that doesn't exist) — worse than not throttling until a real,
broker-confirmed number is available. If a broker starts rejecting orders
at high concurrency, that live feedback is the number to set here, not a
guess made in advance.
"""

from __future__ import annotations

BROKER_ORDER_MIN_INTERVAL_SECONDS: dict[str, float | None] = {
    'dhan':      None,
    'kite':      None,
    'flattrade': None,
}

DEFAULT_ORDER_MIN_INTERVAL_SECONDS: float | None = None


def get_order_rate_limit(broker_name: str) -> float | None:
    """
    Return the minimum seconds required between consecutive order-placement
    calls for this broker, or None if no client-side throttle should be
    applied (the common case today — see module docstring).
    """
    key = str(broker_name or '').strip().lower()
    return BROKER_ORDER_MIN_INTERVAL_SECONDS.get(key, DEFAULT_ORDER_MIN_INTERVAL_SECONDS)
