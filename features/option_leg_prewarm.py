"""
option_leg_prewarm.py
──────────────────────
Proactively subscribes Dhan option-chain tokens for every running
live/fast-forward/forward-test NSE strategy — BEFORE its entry/momentum/
re-entry attempt needs a price, not as a side effect of that attempt.

Root cause this fixes: the FIRST time a leg's (underlying, expiry) is needed,
fetch_full_chain() -> get_broker_rest_quotes() finds the token outside
broker_ticker_manager.chain_subscribed_tokens and takes the slow, blocking
path — dhan_quote_post_blocking()/wait_for_dhan_slot() (broker_gateway.py),
a shared ~1 req/sec rate gate — instead of the fast skip-on-busy path a
genuinely-warm token gets (broker_gateway.py:467-476,576). Today only
admin-configured underlyings get proactively warmed at ticker boot
(dhan_ticker.py's _prewarm_index_chains, default NIFTY+SENSEX only) — any
other running strategy's underlying pays that ~1s wait on its first entry
attempt.

Fix: run this warm-up periodically (and immediately on trade activation) for
every running NSE strategy's underlying+expiry, so by the time entry/
momentum/re-entry actually evaluates price, that token is already in
chain_subscribed_tokens — zero rate-gate wait left on the hot path.
warm_chain_tokens() marks a token "subscribed" synchronously, independent of
any real WS tick having arrived yet (dhan_ticker.py, central_tick_client.py),
so this really is "subscribe earlier," not "wait for data."

Mirrors crypto_leg_prewarm.py — same principle, applied to Dhan's per-token
WS-subscription model (via active_option_tokens + warm_chain_tokens) instead
of Delta Exchange's per-(underlying, expiry) one.
"""

from __future__ import annotations

import logging
import threading
import time

log = logging.getLogger(__name__)

PREWARM_INTERVAL_SECONDS = 30.0


def _resolve_trade_underlying(trade: dict) -> str:
    raw = (
        (trade.get('strategy') or {}).get('Ticker')
        or (trade.get('config') or {}).get('Ticker')
        or trade.get('ticker') or ''
    )
    return str(raw or '').strip().upper()


def _resolve_trade_leg_kinds(trade: dict) -> list[tuple[str, str]]:
    """Every distinct (option_type, expiry_kind) pair this trade's legs
    actually use — same field-resolution order execution_socket.py itself
    uses at entry time (see its _resolve_leg_cfg-adjacent code around line
    3441-3453), so prewarm targets the exact expiry entry will ask for."""
    strategy_cfg = trade.get('strategy') or {}
    leg_list = (
        strategy_cfg.get('ListOfLegConfigs')
        or (trade.get('config') or {}).get('LegConfigs')
        or []
    )
    if isinstance(leg_list, dict):
        leg_list = list(leg_list.values())
    pairs: set[tuple[str, str]] = set()
    for lc in leg_list:
        if not isinstance(lc, dict):
            continue
        contract_cfg = lc.get('ContractType') or {}
        option_raw = str(
            contract_cfg.get('Option')
            or lc.get('option')
            or lc.get('option_type')
            or lc.get('InstrumentKind')
            or ''
        )
        option_type = (option_raw.split('.')[-1] if '.' in option_raw else option_raw) or 'CE'
        expiry_kind = str(
            contract_cfg.get('Expiry')
            or lc.get('expiry_kind')
            or lc.get('ExpiryKind')
            or 'ExpiryType.Weekly'
        )
        pairs.add((option_type.upper(), expiry_kind))
    return list(pairs) or [('CE', 'ExpiryType.Weekly'), ('PE', 'ExpiryType.Weekly')]


def _prewarm_one_trade(trade: dict) -> int:
    from features.broker_gateway import _active_broker
    if _active_broker() != 'dhan':
        return 0  # Kite fetches the whole chain fresh per-request — no WS subscription to warm.

    underlying = _resolve_trade_underlying(trade)
    if not underlying:
        return 0

    from features.mongo_data import MongoData
    from features.execution_socket import _resolve_expiry_from_tokens
    from features.market_feed_tokens import active_token_broker_filter
    from features.broker_gateway import broker_ticker_manager

    db = MongoData()
    try:
        tok_col = db._db['active_option_tokens']
        broker_filter = {}
        try:
            broker_filter = active_token_broker_filter(db)
        except Exception:
            pass
        trade_date = time.strftime('%Y-%m-%d')

        resolved_expiries: set[str] = set()
        for option_type, expiry_kind in _resolve_trade_leg_kinds(trade):
            try:
                expiry = _resolve_expiry_from_tokens(
                    tok_col, underlying, option_type, trade_date, expiry_kind,
                    broker_filter=broker_filter,
                )
                if expiry:
                    resolved_expiries.add(expiry)
            except Exception as exc:
                log.debug(
                    '[option_leg_prewarm] expiry resolve error underlying=%s opt=%s kind=%s: %s',
                    underlying, option_type, expiry_kind, exc,
                )

        touched = 0
        for expiry in resolved_expiries:
            try:
                docs = list(tok_col.find(
                    {'broker': 'dhan', 'instrument': underlying, 'expiry': {'$regex': f'^{expiry}'}},
                    {'_id': 0, 'token': 1, 'tokens': 1, 'ws_segment': 1},
                ))
                by_segment: dict[str, list[str]] = {}
                for d in docs:
                    tok = str(d.get('token') or d.get('tokens') or '').strip()
                    if tok:
                        by_segment.setdefault(str(d.get('ws_segment') or 'NSE_FNO'), []).append(tok)
                for segment, ids in by_segment.items():
                    broker_ticker_manager.warm_chain_tokens(ids, segment)
                    touched += len(ids)
            except Exception as exc:
                log.debug('[option_leg_prewarm] warm error underlying=%s expiry=%s: %s', underlying, expiry, exc)
        return touched
    finally:
        db.close()


def prewarm_tick() -> None:
    """One pass — call at boot and on a periodic timer. Bounded by running
    NSE strategy count."""
    try:
        from features.mongo_data import MongoData
        from features.execution_socket import _load_running_trade_records
    except Exception as exc:
        log.debug('[option_leg_prewarm] import error: %s', exc)
        return

    db = MongoData()
    try:
        trade_date = time.strftime('%Y-%m-%d')
        total = 0
        for mode in ('live', 'fast-forward', 'forward-test'):
            try:
                records = _load_running_trade_records(db, trade_date, activation_mode=mode, scope='nse')
            except Exception as exc:
                log.debug('[option_leg_prewarm] load error mode=%s: %s', mode, exc)
                continue
            for trade in records:
                total += _prewarm_one_trade(trade)
        if total:
            log.info('[option_leg_prewarm] warmed %d tokens', total)
    finally:
        db.close()


def _loop() -> None:
    while True:
        try:
            prewarm_tick()
        except Exception:
            log.exception('[option_leg_prewarm] loop error')
        time.sleep(PREWARM_INTERVAL_SECONDS)


_started = False
_start_lock = threading.Lock()


def ensure_started() -> None:
    """Idempotent — safe to call from every monitor-start path (boot
    auto-start and the manual admin toggle alike)."""
    global _started
    if _started:
        return
    with _start_lock:
        if _started:
            return
        _started = True
        threading.Thread(target=_loop, daemon=True, name='option_leg_prewarm').start()
        log.info('[option_leg_prewarm] started interval=%ss', PREWARM_INTERVAL_SECONDS)
