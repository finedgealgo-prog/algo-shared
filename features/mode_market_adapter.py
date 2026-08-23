"""
mode_market_adapter.py
──────────────────────
Single import boundary for mode-specific market-data adapters.

Why this file exists
────────────────────
execution_socket.py is the shared orchestration layer. It should not grow
direct knowledge of which mode file owns which price-fetch logic.

This registry keeps that mapping in one place:
  algo-backtest -> algo_backtest_event
  live          -> live_event
  fast-forward  -> fast_forward_event
"""

from __future__ import annotations

from typing import Any

from features import algo_backtest_event, delta_event, fast_forward_event, live_event
from features.delta_event import is_crypto_underlying


def _is_delta_trade(trade: dict | None) -> bool:
    # Real trade docs store "BTCUSD"/"ETHUSD" in ticker/Ticker (confirmed from
    # a live activated trade), not the bare "BTC"/"ETH" Delta's own API params
    # use — is_crypto_underlying (delta_event.py) is the single normalizer
    # every Delta-detection check in this codebase must go through, not a
    # local exact-match copy (an earlier exact-match version of this function
    # silently never matched any real trade because of exactly this gap).
    return is_crypto_underlying(
        (trade or {}).get('ticker')
        or ((trade or {}).get('config') or {}).get('Ticker')
        or ((trade or {}).get('strategy') or {}).get('Ticker')
        or ''
    )


def resolve_market_event_adapter(activation_mode: str | None = None, trade: dict | None = None):
    """
    trade is optional and additive — every existing call site that only
    passes activation_mode is unaffected (Delta detection simply can't fire
    without a trade to inspect, so it silently falls through to the existing
    mode-only resolution exactly as before this parameter existed).
    """
    if trade is not None and _is_delta_trade(trade):
        normalized_mode = str(activation_mode or '').strip()
        if normalized_mode in ('live', 'fast-forward', 'forward-test'):
            return delta_event
    normalized_mode = str(activation_mode or 'algo-backtest').strip() or 'algo-backtest'
    if normalized_mode == 'live':
        return live_event
    if normalized_mode in ('fast-forward', 'forward-test'):
        return fast_forward_event
    return algo_backtest_event


def get_latest_chain_doc(
    chain_col,
    underlying: str,
    expiry: str,
    strike: Any,
    option_type: str,
    trade_date: str,
    market_cache: dict | None = None,
    activation_mode: str | None = None,
) -> dict:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_latest_chain_doc(
        chain_col, underlying, expiry, strike, option_type, trade_date, market_cache,
    )


def get_chain_doc_at_time(
    chain_col,
    underlying: str,
    expiry: str,
    strike: Any,
    option_type: str,
    snapshot_ts: str,
    market_cache: dict | None = None,
    activation_mode: str | None = None,
) -> dict:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_chain_doc_at_time(
        chain_col, underlying, expiry, strike, option_type, snapshot_ts, market_cache,
    )


def get_chain_doc_by_token(
    chain_col,
    token: str,
    snapshot_ts: str,
    activation_mode: str | None = None,
) -> dict:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_chain_doc_by_token(chain_col, token, snapshot_ts)


def get_spot_doc_at_time(
    index_spot_col,
    underlying: str,
    snapshot_ts: str,
    market_cache: dict | None = None,
    activation_mode: str | None = None,
) -> dict:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_spot_doc_at_time(index_spot_col, underlying, snapshot_ts, market_cache)


def get_spot_price(
    index_spot_col,
    underlying: str,
    snapshot_ts: str,
    market_cache: dict | None = None,
    activation_mode: str | None = None,
) -> float:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_spot_price(index_spot_col, underlying, snapshot_ts, market_cache)


def get_option_ltp(
    chain_col,
    underlying: str,
    expiry: str,
    strike: Any,
    option_type: str,
    snapshot_ts: str,
    market_cache: dict | None = None,
    fallback: float = 0.0,
    activation_mode: str | None = None,
) -> float:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_option_ltp(
        chain_col, underlying, expiry, strike, option_type, snapshot_ts, market_cache, fallback,
    )


def get_open_legs_ltp_array(
    chain_col,
    open_legs: list[dict],
    underlying: str,
    snapshot_ts: str,
    market_cache: dict | None = None,
    activation_mode: str | None = None,
) -> list[dict]:
    adapter = resolve_market_event_adapter(activation_mode)
    return adapter.get_open_legs_ltp_array(
        chain_col, open_legs, underlying, snapshot_ts, market_cache,
    )


def resolve_entry_price_for_mode(
    db,
    trade: dict,
    token: str,
    symbol: str,
    fallback_price: float,
) -> tuple[float, str]:
    adapter = resolve_market_event_adapter(str(trade.get('activation_mode') or '').strip())
    resolver = getattr(adapter, 'resolve_fast_forward_entry_price', None)
    if callable(resolver):
        return resolver(db, trade, token, symbol, fallback_price)
    return fallback_price, 'default'


def resolve_pending_entry_snapshot_for_mode(
    db,
    trade: dict,
    leg_cfg: dict,
    *,
    now_ts: str,
) -> dict:
    # Both live and fast-forward use the same live resolver (Delta trades route to
    # delta_event's twin of it — see resolve_market_event_adapter's trade-aware
    # dispatch above; NSE trades are completely unaffected, same live_event as before).
    # Order placement is the only difference — handled separately in execution_socket.py.
    activation_mode = str(trade.get('activation_mode') or '').strip()
    if activation_mode in ('live', 'fast-forward', 'forward-test'):
        adapter = resolve_market_event_adapter(activation_mode, trade)
        resolver = getattr(adapter, 'resolve_live_pending_entry_snapshot', None)
        if callable(resolver):
            return resolver(db, trade, leg_cfg, now_ts=now_ts) or {}
    return {}


def resolve_entry_execution_payload_for_mode(
    db,
    trade: dict,
    leg: dict,
    *,
    now_ts: str,
) -> dict:
    # Both live and fast-forward use the same live resolver (Delta trades route to
    # delta_event's twin of it — see resolve_market_event_adapter's trade-aware
    # dispatch above; NSE trades are completely unaffected, same live_event as before).
    # Order placement is the only difference — handled separately in execution_socket.py.
    activation_mode = str(trade.get('activation_mode') or '').strip()
    if activation_mode in ('live', 'fast-forward', 'forward-test'):
        adapter = resolve_market_event_adapter(activation_mode, trade)
        resolver = getattr(adapter, 'resolve_live_entry_execution_payload', None)
        if callable(resolver):
            return resolver(db, trade, leg, now_ts=now_ts) or {}
    return {}


__all__ = [
    'resolve_market_event_adapter',
    'get_latest_chain_doc',
    'get_chain_doc_at_time',
    'get_chain_doc_by_token',
    'get_spot_doc_at_time',
    'get_spot_price',
    'get_option_ltp',
    'get_open_legs_ltp_array',
    'resolve_entry_price_for_mode',
    'resolve_pending_entry_snapshot_for_mode',
    'resolve_entry_execution_payload_for_mode',
]
