"""
async_live_order_manager.py
─────────────────────────────
Phase 2 of the async entry-processing migration (see async_entry_engine.py
for Phase 1 — fast-forward mode, zero broker risk). This module is the
async twin of live_order_manager.place_live_entry_order(), scoped to
activation_mode == 'live' orders placed through Dhan specifically.

Status: BUILT BUT NOT WIRED INTO THE LIVE ENTRY PATH YET. Same posture as
async_kite_order.py — this exists so the async entry engine has a correct,
ready-to-use primitive, but the caller-side wiring (live_tick_dispatcher.py
routing 'live' mode through this instead of the ThreadPoolExecutor path)
is a separate change that must not happen until this has been exercised
against a real (ideally paper-mode-first) Dhan account and its behavior
compared line-for-line against place_live_entry_order()'s for a range of
order types (MARKET, LIMIT, SL, SL-M, MPP) and both position sides.

Design — mirrors live_order_manager.place_live_entry_order() exactly,
not reimplemented from scratch:
  - Every PURE helper (no I/O: config resolution, buffer/tick-size math,
    MPP protection %, depth-walk arithmetic) is imported and called
    unchanged from live_order_manager.py — same functions the sync path
    uses today, so pricing behavior cannot drift between the two paths.
  - Every I/O call that ISN'T the actual broker HTTP request (broker
    credential lookup, market depth quote, conflict-detection query,
    security_id resolution, post-order bookkeeping) is dispatched via
    asyncio.to_thread(...), calling the existing, unmodified, already-
    tested sync functions — not reimplemented. These are comparatively
    infrequent, low-latency-impact calls; native-async-ifying them adds
    real risk for little gain.
  - The ONE call natively rewritten as async is the broker order-placement
    HTTP request itself (async_dhan_order.async_place_order) — the single
    highest-frequency, most-parallelism-sensitive operation in this whole
    path, and the only one worth the extra engineering care of a true
    async implementation instead of a thread-pool dispatch.

Order-service hop: place_live_entry_order() places orders via a second
internal HTTP hop through algo.order (see live_order_manager.py's
_remote_place_broker_order / ORDER_SERVICE_URL). This module intentionally
skips that hop and calls Dhan directly via async_dhan_order — algo.order's
own broker-adapter call for Dhan is exactly DhanAdapter.place_order(),
which this module's async_dhan_order twin already replicates line-for-line
(see async_dhan_order.py's docstring for the source mapping), so nothing
algo.order does for a Dhan order is skipped, only the extra hop that
forwarded to it. This does bypass algo.order's audit/bookkeeping side
effects for OTHER brokers' shared code paths (none apply to Dhan) and its
role as the single point every domain (simulator/scanner/signal) funnels
through — acceptable for this migration's 'live' mode only, but should be
called out explicitly if this module's scope ever grows to routing
non-Dhan brokers the same way.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading

from features.async_mongo import get_async_db
from features.mongo_data import MongoData

from features.live_order_manager import (  # noqa: E402
    _ORDER_TYPE_MARKET,
    _ORDER_TYPE_MPP,
    _ORDER_TYPE_LIMIT,
    _ORDER_TYPE_SL,
    _ORDER_TYPE_SLM,
    _MIS,
    _NRML,
    _ORDER_STATUS_OPEN,
    _ORDER_STATUS_COMPLETE,
    _TXN_BUY,
    _TXN_SELL,
    _apply_buffer,
    _build_simulated_live_order_id,
    _clamp_limit_price,
    _dhan_broker_kwargs_for_leg,
    _expected_leg_option_type,
    _extract_option_type_from_symbol,
    _find_existing_trade_option_conflicts,
    _get_market_depth,
    _is_live_order_punch_enabled,
    _is_sell,
    _mpp_protection_pct,
    _register_active_entry_order,
    _resolve_entry_order_config,
    _resolve_exchange,
    _round_to_tick,
    _safe_float,
    _save_broker_order,
    _sl_limit_price,
    _walk_depth_for_qty,
    get_broker_for_trade,
)
from features.dhan_broker import _is_dhan_doc
from features.async_dhan_order import AsyncDhanOrderError, async_place_order as async_dhan_place_order
from features.telegram_notifier import notify_admin

log = logging.getLogger(__name__)


async def _async_resolve_dhan_credentials(adb, trade: dict) -> tuple[str, str] | None:
    """
    Async equivalent of get_broker_for_trade(...) — but resolves only the
    raw client_id/access_token, not a full DhanAdapter instance (this
    module doesn't need the adapter object, only its credentials, since
    async_dhan_order.async_place_order takes them directly). Returns None
    for anything that isn't an enabled Dhan broker_configuration doc —
    caller must fall back to the sync path for non-Dhan brokers, same as
    get_broker_for_trade's "no fallback to a different account" contract.
    """
    broker_id = str(trade.get('broker') or '').strip()
    if not broker_id:
        return None
    try:
        from bson import ObjectId
        broker_doc = await adb['broker_configuration'].find_one(
            {'_id': ObjectId(broker_id)},
            {'access_token': 1, 'user_id': 1, 'name': 1, 'broker_icon': 1, 'broker_user_id': 1},
        ) or {}
    except Exception as exc:
        log.debug('[ASYNC LIVE ORDER] broker lookup error broker=%s: %s', broker_id, exc)
        return None
    if not _is_dhan_doc(broker_doc):
        return None
    access_token = str(broker_doc.get('access_token') or '').strip()
    client_id = str(broker_doc.get('broker_user_id') or broker_doc.get('user_id') or '').strip()
    if not access_token or not client_id:
        return None
    return client_id, access_token


async def async_place_live_entry_order(
    trade: dict,
    leg: dict,
    leg_cfg: dict,
    symbol: str,
    qty: int,
    ltp: float,
    force_order_type: str = '',
    force_limit_price: float = 0.0,
    force_trigger_price: float = 0.0,
) -> dict:
    """
    Async twin of live_order_manager.place_live_entry_order(), Dhan only.
    Same return-dict contract:
      order_id / order_type / limit_price / trigger_price / order_status / error

    Returns order_status='FAILED' with error='not_dhan_broker' for any
    trade whose resolved broker isn't Dhan — caller must fall back to
    place_live_entry_order() (sync) for those, this module doesn't cover
    them yet.
    """
    trade_id = str(trade.get('_id') or '')
    leg_id = str(leg.get('id') or '')
    adb = get_async_db()

    if str(trade.get('activation_mode') or '').strip() != 'live':
        return {'order_id': '', 'order_type': _ORDER_TYPE_MARKET, 'limit_price': ltp,
                'trigger_price': 0.0, 'order_status': 'FAILED', 'error': 'not_live_mode'}

    if not symbol:
        return {'order_id': '', 'order_type': _ORDER_TYPE_MARKET, 'limit_price': ltp,
                'trigger_price': 0.0, 'order_status': 'FAILED', 'error': 'no_symbol'}

    expected_option_type = _expected_leg_option_type(leg, leg_cfg)
    resolved_option_type = _extract_option_type_from_symbol(symbol)
    if expected_option_type and resolved_option_type and expected_option_type != resolved_option_type:
        return {
            'order_id': '', 'order_type': _ORDER_TYPE_MARKET, 'limit_price': ltp,
            'trigger_price': 0.0, 'order_status': 'BLOCKED',
            'error': f'option_type_mismatch:{expected_option_type}!={resolved_option_type}',
        }

    creds = await _async_resolve_dhan_credentials(adb, trade)
    if creds is None:
        return {'order_id': '', 'order_type': _ORDER_TYPE_MARKET, 'limit_price': ltp,
                'trigger_price': 0.0, 'order_status': 'FAILED', 'error': 'not_dhan_broker'}
    client_id, access_token = creds

    cfg = _resolve_entry_order_config(leg_cfg)
    position_str = str(leg.get('position') or 'PositionType.Sell')
    is_sell = _is_sell(position_str)
    txn_type = _TXN_SELL if is_sell else _TXN_BUY
    is_buy_order = not is_sell

    product_raw = str((leg_cfg.get('ProductType') or leg_cfg.get('Product') or _NRML)).upper()
    product = _MIS if 'MIS' in product_raw else _NRML
    exchange = _resolve_exchange(symbol, trade, leg)

    order_type = cfg['order_type']
    limit_buffer = cfg['limit_buffer']
    trigger_buffer = cfg['trigger_buffer']
    buffer_type = cfg['buffer_type']

    limit_price = 0.0
    trigger_price = 0.0
    dhan_order_type = str(force_order_type or order_type).strip() or order_type

    if force_order_type:
        limit_price = _safe_float(force_limit_price)
        trigger_price = _safe_float(force_trigger_price)
    elif order_type == _ORDER_TYPE_MPP:
        # get_broker_for_trade + _get_market_depth are both sync (the latter's WS-fast
        # path is in-memory dict reads via broker_ticker_manager, its REST fallback is
        # a real blocking call) — off the event loop via to_thread rather than native
        # async, same rationale as this module's docstring.
        db = MongoData()
        try:
            kite = await asyncio.to_thread(get_broker_for_trade, db, trade)
            buy_depth, sell_depth = await asyncio.to_thread(_get_market_depth, kite, symbol, exchange)
        finally:
            db.close()
        consume_side = sell_depth if is_buy_order else buy_depth
        walked_price, fully_covered = _walk_depth_for_qty(consume_side, qty)
        if walked_price <= 0:
            log.error('[ASYNC LIVE ORDER] MPP entry blocked symbol=%s qty=%d side=%s — no live depth',
                       symbol, qty, 'ask' if is_buy_order else 'bid')
            notify_admin(
                'mpp_price_unresolved',
                f'MPP entry price unavailable for {symbol} (qty={qty}) — order NOT placed. '
                f'trade={trade_id} leg={leg_id}',
            )
            return {'order_id': '', 'order_type': _ORDER_TYPE_MPP, 'limit_price': 0.0,
                    'trigger_price': 0.0, 'order_status': 'FAILED', 'error': 'mpp_price_unavailable'}
        if not fully_covered:
            log.warning('[ASYNC LIVE ORDER] MPP symbol=%s qty=%d not fully covered — pricing off %.2f',
                        symbol, qty, walked_price)
            notify_admin(
                'mpp_depth_insufficient',
                f'MPP entry for {symbol} qty={qty} exceeds visible {"ask" if is_buy_order else "bid"}-side depth — '
                f'priced off deepest level {walked_price}, remainder may not fill immediately. trade={trade_id} leg={leg_id}',
            )
        pct = _mpp_protection_pct(ltp, is_option=True)
        raw_price = walked_price * (1 + pct / 100) if is_buy_order else walked_price * (1 - pct / 100)
        limit_price = _clamp_limit_price(raw_price, is_buy_order)
        dhan_order_type = _ORDER_TYPE_LIMIT
    elif order_type == _ORDER_TYPE_LIMIT:
        if trigger_buffer > 0:
            trigger_price = _apply_buffer(ltp, trigger_buffer, buffer_type, is_buy_order)
            limit_price = _apply_buffer(trigger_price, limit_buffer, buffer_type, is_buy_order)
            dhan_order_type = _ORDER_TYPE_SL
        else:
            limit_price = _apply_buffer(ltp, limit_buffer, buffer_type, is_buy_order)
            dhan_order_type = _ORDER_TYPE_LIMIT

    try:
        # FlatTrade-originated SL-MKT->SL-LMT conversion — kept unconditional to match
        # place_live_entry_order()'s exact current behavior (see that function's own
        # comment); narrowing this to FlatTrade-only would be a real behavior change,
        # not a like-for-like port.
        if dhan_order_type == _ORDER_TYPE_SLM:
            dhan_order_type = _ORDER_TYPE_SL
            if not limit_price:
                is_buy = (txn_type == _TXN_BUY)
                limit_price = _sl_limit_price(trigger_price, is_sell_position=not is_buy)
        if limit_price > 0:
            limit_price = _round_to_tick(limit_price, round_up=(txn_type == _TXN_BUY))
        if trigger_price > 0:
            trigger_price = _round_to_tick(trigger_price, round_up=(txn_type == _TXN_BUY))
        if dhan_order_type not in (_ORDER_TYPE_LIMIT, _ORDER_TYPE_SL):
            limit_price = 0.0 if dhan_order_type not in (_ORDER_TYPE_LIMIT, _ORDER_TYPE_SL) else limit_price
        if dhan_order_type != _ORDER_TYPE_SL:
            trigger_price = 0.0 if dhan_order_type != _ORDER_TYPE_SL else trigger_price

        db = MongoData()
        try:
            same_option_legs = await asyncio.to_thread(
                _find_existing_trade_option_conflicts, db, trade_id, leg_id,
                expected_option_type or resolved_option_type,
            )
        finally:
            db.close()
        if same_option_legs:
            return {
                'order_id': '', 'order_type': dhan_order_type, 'exchange': exchange,
                'limit_price': limit_price, 'trigger_price': trigger_price,
                'order_status': 'BLOCKED', 'error': 'duplicate_option_type_before_order',
            }

        if not _is_live_order_punch_enabled():
            simulated_order_id = _build_simulated_live_order_id(trade_id, leg_id, 'entry')
            return {
                'order_id': simulated_order_id, 'order_type': dhan_order_type, 'exchange': exchange,
                'limit_price': limit_price, 'trigger_price': trigger_price,
                'order_status': _ORDER_STATUS_COMPLETE, 'convert_after': 0, 'error': '',
            }

        db = MongoData()
        try:
            broker_kwargs = await asyncio.to_thread(
                _dhan_broker_kwargs_for_leg, db, trade, leg.get('expiry_date'), leg.get('strike'), leg.get('option'),
            )
        finally:
            db.close()
        security_id = str(broker_kwargs.get('security_id') or '')
        exchange_segment = str(broker_kwargs.get('exchange_segment') or '')
        if not security_id:
            log.error('[ASYNC LIVE ORDER] Dhan security_id not resolved trade=%s leg=%s symbol=%s',
                       trade_id, leg_id, symbol)
            return {
                'order_id': '', 'order_type': dhan_order_type, 'limit_price': limit_price,
                'trigger_price': trigger_price, 'order_status': 'FAILED', 'error': 'security_id_not_resolved',
            }

        try:
            order_id = await async_dhan_place_order(
                client_id, access_token,
                security_id=security_id,
                exchange_segment=exchange_segment or ('BFO' if exchange == 'BFO' else 'NFO'),
                transaction_type=txn_type,
                quantity=int(qty),
                order_type=dhan_order_type,
                product=product,
                price=limit_price,
                trigger_price=trigger_price,
            )
        except AsyncDhanOrderError as exc:
            log.error('[ASYNC LIVE ORDER FAILED] trade=%s leg=%s symbol=%s: %s', trade_id, leg_id, symbol, exc)
            return {
                'order_id': '', 'order_type': dhan_order_type, 'limit_price': limit_price,
                'trigger_price': trigger_price, 'order_status': 'FAILED', 'error': str(exc),
            }

        await asyncio.to_thread(_register_active_entry_order, order_id)
        db = MongoData()
        try:
            # broker=None here matches place_live_entry_order()'s exact existing behavior
            # for Dhan, not a gap introduced by this async port: _broker_type_label()
            # (live_order_manager.py) only special-cases FlatTradeAdapter and falls
            # through to 'kite' for anything else, including a real DhanAdapter instance
            # — so the sync path already records broker_type='kite' for Dhan orders
            # today. Pre-existing, out of scope for this port; flagging so it isn't
            # mistaken for a regression introduced here.
            await asyncio.to_thread(
                _save_broker_order, db, trade, None, order_id, 'entry',
                symbol, exchange, txn_type, qty, dhan_order_type, limit_price, trigger_price, product,
                leg_id=leg_id,
            )
        finally:
            db.close()

        return {
            'order_id': order_id, 'order_type': dhan_order_type, 'exchange': exchange,
            'limit_price': limit_price, 'trigger_price': trigger_price,
            'order_status': _ORDER_STATUS_OPEN, 'convert_after': cfg['convert_after'], 'error': '',
        }
    except Exception as exc:
        log.error('[ASYNC LIVE ORDER FAILED] trade=%s leg=%s symbol=%s: %s', trade_id, leg_id, symbol, exc)
        return {
            'order_id': '', 'order_type': dhan_order_type, 'limit_price': limit_price,
            'trigger_price': trigger_price, 'order_status': 'FAILED', 'error': str(exc),
        }


# ── Sync bridge — for wiring into the existing (unchanged) sync entry pipeline ──
#
# The full live entry pipeline (_try_enter_pending_leg / _build_mode_entry_order_payload
# in execution_socket.py / live_order_manager.py) stays exactly as it is today —
# sync, running inside live_tick_dispatcher.py's proven 90-worker ThreadPoolExecutor.
# Rewriting THAT whole pipeline to native async (mirroring async_entry_engine.py's
# fast-forward architecture) is real-money-critical, much larger surface area, and
# deliberately NOT attempted in this pass — see this module's docstring.
#
# What this bridge gives the existing sync pipeline: the ONE call proven to matter
# most for latency (the actual broker HTTP request) now goes through async_dhan_order's
# native async client — no per-call thread-pool dispatch through algo.order's own
# executor, no second internal HTTP hop through algo.order at all — while every other
# already-proven, already-tested piece of the entry pipeline is completely untouched.
#
# Gated behind ASYNC_LIVE_ENTRY_ENABLED (default OFF, same convention as
# async_entry_engine.py's ASYNC_FAST_FORWARD_ENTRY_ENABLED) — this is real broker
# order placement for real money and has not yet been exercised against a live Dhan
# account from this environment. Flip the flag on only after placing at least one
# real (small-size) test order through it and confirming order_id/fill/status all
# match what the sync path would have produced for the same inputs.

_bridge_loop: asyncio.AbstractEventLoop | None = None
_bridge_loop_lock = threading.Lock()


def _env_flag_enabled(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, '')).strip().lower()
    if not raw:
        return default
    return raw in {'1', 'true', 'yes', 'on'}


def async_live_entry_enabled() -> bool:
    return _env_flag_enabled('ASYNC_LIVE_ENTRY_ENABLED', default=False)


def _get_bridge_loop() -> asyncio.AbstractEventLoop:
    global _bridge_loop
    if _bridge_loop is None:
        with _bridge_loop_lock:
            if _bridge_loop is None:
                new_loop = asyncio.new_event_loop()

                def _run() -> None:
                    asyncio.set_event_loop(new_loop)
                    new_loop.run_forever()

                threading.Thread(target=_run, daemon=True, name='async_live_order_bridge_loop').start()
                _bridge_loop = new_loop
    return _bridge_loop


def place_live_entry_order_async_bridge(
    trade: dict,
    leg: dict,
    leg_cfg: dict,
    symbol: str,
    qty: int,
    ltp: float,
    force_order_type: str = '',
    force_limit_price: float = 0.0,
    force_trigger_price: float = 0.0,
    timeout_seconds: float = 15.0,
) -> dict | None:
    """
    Sync-callable entry point for execution_socket.py's existing (unchanged)
    sync entry pipeline — schedules async_place_live_entry_order onto this
    module's dedicated event loop and blocks the calling thread pool worker
    until it finishes, same "block until done" contract
    live_tick_dispatcher._run_momentum_for_live_ff already uses for Phase 1.

    Returns None (never raises) on any bridge-level failure (timeout, broker
    resolution returning 'not_dhan_broker', event-loop scheduling error) —
    caller must treat None exactly like "this path doesn't apply, use the
    sync place_live_entry_order() instead," not as an order failure. A
    genuine order failure still returns the normal
    {'order_status': 'FAILED', ...} dict, same contract as the sync function.
    """
    # Only 'not_dhan_broker' means "this path doesn't apply" — every other error
    # value (not_live_mode, no_symbol, mpp_price_unavailable, FAILED from a real
    # broker rejection, etc.) is a genuine result the sync path would also have
    # produced, and must be returned as-is, not treated as a fallback signal.
    _fallback_errors = {'not_dhan_broker'}
    try:
        loop = _get_bridge_loop()
        future = asyncio.run_coroutine_threadsafe(
            async_place_live_entry_order(
                trade, leg, leg_cfg, symbol, qty, ltp,
                force_order_type, force_limit_price, force_trigger_price,
            ),
            loop,
        )
        result = future.result(timeout=timeout_seconds)
    except Exception as exc:
        log.error('[ASYNC LIVE ORDER BRIDGE] error trade=%s leg=%s: %s',
                   str(trade.get('_id') or ''), str(leg.get('id') or ''), exc)
        return None
    if result.get('error') in _fallback_errors:
        return None
    return result
