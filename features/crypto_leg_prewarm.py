"""
crypto_leg_prewarm.py
────────────────────────
Proactively subscribes Delta Exchange option-leg contracts for every
running live/fast-forward/forward-test crypto strategy — BEFORE its
entry/momentum/re-entry attempt needs a price, not as a side effect of
that attempt.

Root cause this fixes (traced by reading delta_event.py's
resolve_live_pending_entry_snapshot -> delta_exchange_ws._get_delta_chain
-> ensure_subscribed): the FIRST time a crypto leg's (underlying, expiry)
pair is needed, ensure_subscribed() does, cold:
  1. list_expiries(underlying)  — REST call (unless already cached)
  2. list_products(underlying)  — REST call
  3. sends the WS subscribe message
  4. the caller (_get_delta_chain) then reads get_chain_snapshot(), which
     only returns data once every subscribed symbol has a FRESH WS tick —
     none do yet immediately after subscribing, so it falls back to
     fetch_option_chain_rest (a THIRD REST round trip) just for this first
     read.
Three chained REST round trips to Delta's API is what produced the
measured 7-10s entry latency for a strategy's first entry attempt.

Fix: run this warm-up periodically (and at boot) for every running crypto
strategy's underlying+expiry, so by the time entry/momentum/re-entry
actually evaluates price, ensure_subscribed() is already a no-op (that
(underlying, expiry) key is already in _subscriptions) and
get_chain_snapshot() already has fresh WS ticks — zero REST round trips
left on the hot path.

Mirrors live_entry_monitor.py's NSE _pre_subscribe_option_tokens — same
principle, applied to Delta's per-(underlying, expiry) subscription model
instead of Kite's per-token one.
"""

from __future__ import annotations

import logging
import threading
import time

log = logging.getLogger(__name__)

PREWARM_INTERVAL_SECONDS = 60.0


def _resolve_trade_underlying(trade: dict) -> str:
    from features.delta_event import normalize_crypto_underlying
    raw = (
        (trade.get('strategy') or {}).get('Ticker')
        or (trade.get('config') or {}).get('Ticker')
        or trade.get('ticker') or ''
    )
    return normalize_crypto_underlying(raw)


def _resolve_trade_expiry_kinds(trade: dict) -> list[str]:
    """Every distinct ExpiryKind this trade's legs actually use — usually
    just one, but a multi-leg strategy could span more than one."""
    leg_configs = (
        (trade.get('strategy') or {}).get('ListOfLegConfigs')
        or (trade.get('config') or {}).get('ListOfLegConfigs')
        or []
    )
    kinds: set[str] = set()
    for cfg in leg_configs:
        if not isinstance(cfg, dict):
            continue
        contract_cfg = cfg.get('ContractType') or {}
        kind = str(
            contract_cfg.get('Expiry')
            or cfg.get('ExpiryKind')
            or cfg.get('expiry_kind')
            or 'ExpiryType.Today'
        )
        kinds.add(kind)
    return list(kinds) or ['ExpiryType.Today']


def _prewarm_one_trade(trade: dict) -> int:
    underlying = _resolve_trade_underlying(trade)
    if not underlying:
        return 0

    from features.delta_exchange_client import list_expiries, resolve_delta_expiry
    from features.delta_exchange_ws import delta_ticker_manager

    trade_date = time.strftime('%Y-%m-%d')
    try:
        available = list_expiries(underlying)
    except Exception as exc:
        log.debug('[crypto_leg_prewarm] list_expiries error underlying=%s: %s', underlying, exc)
        return 0
    if not available:
        return 0

    subscribed = 0
    for expiry_kind in _resolve_trade_expiry_kinds(trade):
        try:
            resolved = resolve_delta_expiry(trade_date, expiry_kind, available)
            if not resolved:
                continue
            delta_ticker_manager.ensure_subscribed(underlying, resolved)
            subscribed += 1
        except Exception as exc:
            log.debug(
                '[crypto_leg_prewarm] ensure_subscribed error underlying=%s kind=%s: %s',
                underlying, expiry_kind, exc,
            )
    return subscribed


def prewarm_tick() -> None:
    """One pass — call at boot and on a periodic timer. Bounded by running
    crypto strategy count, not proportional to any other scale (mirrors
    live_entry_monitor's PRE_SUBSCRIBE_MINUTES window, just DB-query-driven
    here instead of per-strategy-entry-time-driven, since Delta subscription
    is per (underlying, expiry) — coarse-grained and cheap to keep warm for
    every running crypto trade rather than timing it to each one's entry)."""
    try:
        from features.mongo_data import MongoData
        from features.execution_socket import _load_running_trade_records
    except Exception as exc:
        log.debug('[crypto_leg_prewarm] import error: %s', exc)
        return

    db = MongoData()
    try:
        trade_date = time.strftime('%Y-%m-%d')
        total = 0
        for mode in ('live', 'fast-forward', 'forward-test'):
            try:
                records = _load_running_trade_records(db, trade_date, activation_mode=mode, scope='crypto')
            except Exception as exc:
                log.debug('[crypto_leg_prewarm] load error mode=%s: %s', mode, exc)
                continue
            for trade in records:
                total += _prewarm_one_trade(trade)
        if total:
            log.info('[crypto_leg_prewarm] warmed %d (underlying, expiry) subscriptions', total)
    finally:
        db.close()

    prewarm_all_expiries()


# Delta only ever lists a small, bounded number of expiries per underlying
# (measured: 8) — unlike NSE's much larger strike/expiry universe, it's cheap
# and safe to just keep EVERY listed expiry warm for both underlyings,
# instead of only the ExpiryKind values currently configured on running
# trades. This covers "all strikes, all expiries" unconditionally: a new
# strategy activated against ANY expiry Delta currently lists — not just one
# matching an already-running trade's config — still gets a warm WS
# subscription (every strike of that expiry, since ensure_subscribed()
# subscribes the whole chain, not one strike) by the time it needs a price,
# with zero dependency on trade config being read correctly first.
CRYPTO_UNDERLYINGS = ("BTC", "ETH")


def prewarm_all_expiries() -> int:
    """Subscribe every currently-listed expiry for every crypto underlying.
    Idempotent — ensure_subscribed() no-ops on a (underlying, expiry) pair
    already subscribed. Returns count of (underlying, expiry) pairs touched."""
    from features.delta_exchange_ws import delta_ticker_manager

    touched = 0
    for underlying in CRYPTO_UNDERLYINGS:
        try:
            expiries = delta_ticker_manager.get_expiries(underlying)
            for expiry in expiries:
                delta_ticker_manager.ensure_subscribed(underlying, expiry)
                touched += 1
        except Exception as exc:
            log.debug('[crypto_leg_prewarm] prewarm_all_expiries error underlying=%s: %s', underlying, exc)
    return touched


def _loop() -> None:
    while True:
        try:
            prewarm_tick()
        except Exception:
            log.exception('[crypto_leg_prewarm] loop error')
        time.sleep(PREWARM_INTERVAL_SECONDS)


_started = False
_start_lock = threading.Lock()


def ensure_started() -> None:
    """Idempotent — safe to call from every scope='crypto' monitor-start
    path (boot auto-start and the manual admin toggle alike)."""
    global _started
    if _started:
        return
    with _start_lock:
        if _started:
            return
        _started = True
        threading.Thread(target=_loop, daemon=True, name='crypto_leg_prewarm').start()
        log.info('[crypto_leg_prewarm] started interval=%ss', PREWARM_INTERVAL_SECONDS)
