"""
async_dhan_order.py
────────────────────
True async (httpx) order placement against Dhan's v2 REST API — the Dhan
twin of async_kite_order.py, same scope and same safety posture. Bypasses
the synchronous `requests.Session` DhanAdapter.place_order() uses (see
dhan_broker.py) so an entry-processing event loop can have many order
placements in flight at once without any of them queuing behind a bounded
thread pool.

Scope — READ THIS BEFORE WIRING THIS INTO A LIVE PATH:
This module replicates ONLY the raw "place an already-fully-formed order"
HTTP call — the exact equivalent of DhanAdapter.place_order(), traced
line-for-line from dhan_broker.py (see comments below for the exact source
mapping). It deliberately does NOT replicate the order-construction
business logic that live_order_manager.place_live_entry_order() runs
before calling place_order() today — MPP bid/ask protection pricing,
tick-size rounding, same-option conflict detection, security_id
resolution. That logic is real-money-critical and has NOT been ported
here. Until it's ported (in async_live_order_manager.py, alongside this
module — a separate, carefully-tested piece of work) this module must not
be called from the live order-entry path on its own.

Rate limiting: no Dhan order-placement rate limit is documented anywhere
(see broker_order_rate_limits.py) — this module applies whatever limit
that config returns (None today = no throttle), so a future real number,
or a switch to a broker with a different documented limit, is a one-line
config change, not a code change here.

Source mapping (dhan_broker.py's DhanAdapter.place_order):
  URL      : f'{_DHAN_API_BASE}/orders'                       dhan_broker.py:132
  Headers  : access-token / client-id / Content-Type / Accept  dhan_broker.py:63-69
  Method   : POST, JSON body                                   dhan_broker.py:132
  Success  : response json()["orderId"] (or "order_id")        dhan_broker.py:136-137
  Error    : HTTP status not in (200, 201) -> raise             dhan_broker.py:134-135
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

import httpx

from features.broker_order_rate_limits import get_order_rate_limit

log = logging.getLogger(__name__)

_DHAN_API_BASE = 'https://api.dhan.co/v2'
_DEFAULT_TIMEOUT_SECONDS = 10.0

_ORDER_TYPE_TO_DHAN = {'LIMIT': 'LIMIT', 'MARKET': 'MARKET', 'SL': 'STOP_LOSS', 'SL-M': 'STOP_LOSS_MARKET'}


class AsyncDhanOrderError(Exception):
    """Raised when Dhan's API returns an error response for an order call."""

    def __init__(self, message: str, status_code: int = 0):
        super().__init__(message)
        self.status_code = status_code


# One shared httpx.AsyncClient for connection pooling across all order
# placements — created lazily, bound to whichever event loop first uses it.
_client: httpx.AsyncClient | None = None


def _read_int_env(name: str, default: int) -> int:
    raw = str(os.getenv(name) or '').strip()
    if not raw:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except ValueError:
        log.warning('[async_dhan_order] invalid %s=%r, using default %d', name, raw, default)
        return default


def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        # Explicit limits, env-configurable — httpx's own default
        # (max_connections=100) would silently become the real concurrency
        # ceiling once the calling thread pools (execution_socket.py/
        # live_tick_dispatcher.py's entry and momentum batch pools, also
        # env-configurable, default ceiling 3000-4000) are sized past 100 for
        # a mass-entry burst. Mirrors the reference doc's own connection-
        # pooling example (Section 12) — a higher ceiling here costs nothing
        # at today's traffic, since a client only ever opens as many
        # connections as it actually has concurrent in-flight requests.
        _client = httpx.AsyncClient(
            timeout=_DEFAULT_TIMEOUT_SECONDS,
            limits=httpx.Limits(
                max_connections=_read_int_env('DHAN_ASYNC_MAX_CONNECTIONS', 3000),
                max_keepalive_connections=_read_int_env('DHAN_ASYNC_MAX_KEEPALIVE_CONNECTIONS', 500),
            ),
        )
    return _client


# ── Rate gate ──────────────────────────────────────────────────────────────
# Per-process, asyncio-native (not the Mongo-backed cross-process clock the
# quote endpoint uses — see broker_gateway.py's _claim_dhan_slot) since no
# order-placement limit is documented to design a cross-process guarantee
# against yet. If broker_order_rate_limits.py's dhan entry is ever set to a
# real number, this becomes the thing that enforces it; until then
# get_order_rate_limit('dhan') is None and _wait_for_slot is a no-op.
_last_order_call_at: dict[str, float] = {}


async def _wait_for_slot(broker_name: str) -> None:
    min_interval = get_order_rate_limit(broker_name)
    if min_interval is None or min_interval <= 0:
        return
    import asyncio
    now = time.monotonic()
    last = _last_order_call_at.get(broker_name, 0.0)
    wait_for = min_interval - (now - last)
    if wait_for > 0:
        await asyncio.sleep(wait_for)
    _last_order_call_at[broker_name] = time.monotonic()


async def async_place_order(
    client_id: str,
    access_token: str,
    *,
    security_id: str,
    exchange_segment: str,
    transaction_type: str,
    quantity: int,
    order_type: str,
    product: str,
    price: float = 0.0,
    trigger_price: float = 0.0,
    validity: str = 'DAY',
) -> str:
    """
    Place an order against Dhan's v2 REST API directly (async).

    security_id/exchange_segment must already be resolved by the caller
    (same requirement DhanAdapter.place_order() documents — Dhan's
    tradingSymbol convention doesn't encode which week's contract it is,
    so this module never re-derives them from a symbol string).

    Returns the orderId string on success.
    Raises AsyncDhanOrderError on a Dhan-reported error (mirrors the
    exception DhanAdapter.place_order() itself would raise).
    Raises httpx.HTTPError subclasses on network-level failures (timeout,
    connection error) — same class of failure the sync `requests` call
    would surface as a requests exception.
    """
    await _wait_for_slot('dhan')

    dhan_order_type = _ORDER_TYPE_TO_DHAN.get(order_type, 'LIMIT')
    payload: dict[str, Any] = {
        'dhanClientId': client_id,
        'correlationId': f'order_{int(time.time() * 1000)}',
        'transactionType': 'BUY' if transaction_type == 'BUY' else 'SELL',
        'exchangeSegment': exchange_segment,
        'productType': 'INTRADAY' if product == 'MIS' else 'MARGIN',
        'orderType': dhan_order_type,
        'validity': str(validity or 'DAY').upper(),
        'securityId': security_id,
        'quantity': int(quantity),
        'disclosedQuantity': 0,
        'price': round(float(price or 0), 2) if dhan_order_type in ('LIMIT', 'STOP_LOSS') else 0,
        'triggerPrice': round(float(trigger_price or 0), 2),
        'afterMarketOrder': False,
    }
    headers = {
        'access-token': access_token,
        'client-id': client_id,
        'Content-Type': 'application/json',
        'Accept': 'application/json',
    }

    client = _get_client()
    resp = await client.post(f'{_DHAN_API_BASE}/orders', json=payload, headers=headers)

    if resp.status_code not in (200, 201):
        raise AsyncDhanOrderError(
            f'Dhan PlaceOrder failed: HTTP {resp.status_code} {resp.text[:300]}',
            status_code=resp.status_code,
        )
    try:
        data = resp.json() if resp.text else {}
    except ValueError as exc:
        raise AsyncDhanOrderError(f"Couldn't parse JSON response: {resp.text[:300]}") from exc

    return str(data.get('orderId') or data.get('order_id') or '')


async def aclose() -> None:
    """Call on process shutdown to release the pooled httpx connections."""
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
