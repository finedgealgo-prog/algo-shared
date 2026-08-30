"""
delta_event.py
────────────────
Delta Exchange (crypto) market-data adapter for live/fast-forward/forward-test
trades — the Delta twin of live_event.py, following the same "data-only, same
public contract" convention mode_market_adapter.py's registry expects.

Job: expose resolve_live_pending_entry_snapshot / resolve_live_entry_execution_
payload for Delta trades, backed by Delta's own market data (delta_exchange_ws.
delta_ticker_manager, in-memory WS cache — REST fallback via delta_exchange_
client for a cold cache), instead of Kite REST quotes / NSE's Mongo-persisted
option-chain snapshots.

Why not reuse live_event.py's chain-doc functions (get_latest_chain_doc etc.):
those read option_chain_historical_data, a Mongo collection NSE's tick
ingestion continuously writes to (even "live" mode's price lookups partly
depend on that persisted snapshot). Delta ticks are NOT persisted there —
delta_exchange_ws.py only keeps an in-memory cache — so this module reads
that cache (and its REST fallback) directly instead.

Strike selection is NOT reimplemented — shared/features/live_option_chain.py's
select_strike_live (8 entry_kind algorithms: ATM/OTMn/ITMn, PremiumCloseTo
Straddle, StraddlePrice, SyntheticFuture, AtmMultiplier, PremiumRange,
Premium/GEQ/LTE, DeltaRange, Delta-closest) is a pure function of chain rows
+ step/atm once its atm_step_override/atm_strike_override params are passed
(added alongside this module) — every algorithm reused unchanged, just fed a
Delta chain instead of an NSE one, with step/atm sourced from the chain's own
computed strike_interval/atm_strike instead of NSE's hardcoded per-index
table (which doesn't know BTC/ETH and would silently mis-derive them).

token vs symbol: Delta has no separate numeric instrument-token concept the
way Kite does — symbol (e.g. "C-BTC-45000-210826") IS the tradable identity.
Every dict this module returns carries token='' and symbol=<the real Delta
product symbol> — consistent with what select_strike_live itself already
returns for a Delta chain's rows (they carry no 'token' field), and correct
per DeltaExchangeAdapter.place_order's own contract (identifies the
instrument by symbol/security_id resolution, not by "token").
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

log = logging.getLogger(__name__)


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def normalize_crypto_underlying(ticker: str) -> str:
    """
    Canonical Delta-underlying detector/normalizer — the SINGLE source of
    truth every other file's Delta-detection check should call, instead of
    each re-deriving its own.

    A strategy's stored ticker/Ticker field is "BTCUSD"/"ETHUSD" (confirmed
    from a real activated trade doc, not "BTC"/"ETH" alone — that bare form
    is only what Delta's OWN API params (list_products, /v2/products
    underlying_asset_symbols, etc.) and DELTA_CONTRACT_VALUE's dict use
    internally). Every exact-match `underlying in ('BTC', 'ETH')` check built
    against the raw ticker field this session was silently False for every
    real trade because of this mismatch — Delta detection never fired at
    all, despite every downstream piece (delta_event.py, the mode_market_
    adapter dispatch, the momentum branch, the monitor-scheduler crypto
    check) being individually correct once actually reached.

    Returns the bare underlying ("BTC"/"ETH") if `ticker` names a known
    Delta underlying (with or without a trailing "USD" and/or a leading
    "DELTA_"), else ''.

    "DELTA_BTCUSD"/"DELTA_ETHUSD": strategies imported from the Algo Test
    desktop app (.algtst files) carry this Delta-prefixed Ticker instead of
    the admin UI's own "BTCUSD"/"ETHUSD" (see backtest_engine.py's
    CRYPTO_TICKER_MAP, which already resolves both spellings for its own
    narrower purpose — mapping to a parquet symbol= folder). This function
    never learned that second spelling, so an Algo-Test-imported strategy's
    ticker silently failed crypto-detection here too — including inside
    compute_strategy_mtm (trading_core.py), which feeds real SL/Target and
    broker-level square-off decisions: contract_value defaulted to 1.0
    instead of 0.001/0.01, producing a ~1000x/~100x wrong MTM for exactly
    the strategies this was supposed to protect.
    """
    from features.delta_exchange_client import DELTA_CONTRACT_VALUE
    text = str(ticker or '').strip().upper()
    if text.startswith('DELTA_'):
        text = text[6:]
    if text in DELTA_CONTRACT_VALUE:
        return text
    if text.endswith('USD') and text[:-3] in DELTA_CONTRACT_VALUE:
        return text[:-3]
    return ''


def is_crypto_underlying(ticker: str) -> bool:
    return bool(normalize_crypto_underlying(ticker))


_REST_INFLIGHT: dict[tuple, threading.Event] = {}
_REST_RESULT: dict[tuple, dict] = {}
_REST_INFLIGHT_LOCK = threading.Lock()


def _fetch_option_chain_rest_single_flight(underlying: str, expiry: str) -> dict:
    """
    Coalesces concurrent REST-fallback calls for the SAME (underlying,
    expiry) into exactly ONE outbound request.

    Why: at 10-lakh-strategy scale, a burst of strategies all needing an
    expiry that hasn't been WS-warmed yet (e.g. one Delta just listed, or a
    fresh activation burst racing ahead of the next prewarm sweep) would
    otherwise each independently call fetch_option_chain_rest() for the
    exact same underlying+expiry — thousands of redundant, identical REST
    calls for data that's the same for every one of them. Only the FIRST
    caller for a given key actually hits the network; every other
    concurrent caller for that same key blocks on an Event and reuses that
    one result instead of firing its own request.
    """
    key = (underlying, expiry)
    with _REST_INFLIGHT_LOCK:
        existing = _REST_INFLIGHT.get(key)
        if existing is not None:
            is_leader = False
        else:
            existing = threading.Event()
            _REST_INFLIGHT[key] = existing
            is_leader = True

    if not is_leader:
        existing.wait(timeout=10.0)
        return _REST_RESULT.get(key) or {}

    try:
        from features.delta_exchange_client import fetch_option_chain_rest
        result = fetch_option_chain_rest(underlying, expiry) or {}
    except Exception:
        result = {}
    finally:
        with _REST_INFLIGHT_LOCK:
            _REST_RESULT[key] = result
            _REST_INFLIGHT.pop(key, None)
        existing.set()
    return result


def _get_delta_chain(underlying: str, expiry: str = '') -> dict:
    """
    WS-first (delta_ticker_manager.get_chain_snapshot — instant, no REST) with
    a single-flight REST fallback (_fetch_option_chain_rest_single_flight)
    for a cold/stale cache — see that function's docstring for why a naive
    per-caller REST fallback doesn't scale once many strategies can hit the
    same cold (underlying, expiry) at once. ensure_subscribed() both resolves
    the nearest expiry (when none given) and starts/extends the WS
    subscription — cheap to call every time, no-ops once already subscribed.
    """
    from features.delta_exchange_ws import delta_ticker_manager
    resolved_expiry = delta_ticker_manager.ensure_subscribed(underlying, expiry)
    if not resolved_expiry:
        return {}
    snapshot = delta_ticker_manager.get_chain_snapshot(underlying, resolved_expiry)
    if snapshot:
        return snapshot
    try:
        return _fetch_option_chain_rest_single_flight(underlying, resolved_expiry)
    except Exception as exc:
        log.warning('[DELTA EVENT] chain fetch failed underlying=%s expiry=%s: %s', underlying, resolved_expiry, exc)
        return {}


def _get_delta_ltp(symbol: str) -> float:
    """Single-symbol live price read — WS cache first, no REST fallback (a
    single missing tick isn't worth a REST round trip; the caller already has
    a chain-derived ltp as its primary source, this is only the fast-path
    refresh — see resolve_live_entry_execution_payload).

    Returns raw points (Delta's own quoted mark_price, unscaled) — same
    convention as entry_trade.price now uses (see resolve_live_pending_entry_
    snapshot's mark_raw comment). NOT contract_value-scaled: callers that need
    a real $ figure (MTM, margin) must apply DELTA_CONTRACT_VALUE themselves —
    see trading_core.compute_strategy_mtm."""
    if not symbol:
        return 0.0
    from features.delta_exchange_ws import delta_ticker_manager
    ticker = delta_ticker_manager.get_ticker(symbol)
    if not ticker:
        return 0.0
    return _safe_float(ticker.get('mark_price'))


def _get_delta_bid_ask(symbol: str) -> tuple[float, float]:
    """(best_bid, best_ask) from the same cached WS ticker _get_delta_ltp reads
    — raw points like mark_price, not contract_value-scaled. Returns (0.0, 0.0)
    when the ticker or its order-book quotes aren't cached (e.g. thin/no resting
    depth); callers must fall back to mark price in that case."""
    if not symbol:
        return 0.0, 0.0
    from features.delta_exchange_ws import delta_ticker_manager
    ticker = delta_ticker_manager.get_ticker(symbol)
    if not ticker:
        return 0.0, 0.0
    quotes = ticker.get('quotes') or {}
    return _safe_float(quotes.get('best_bid')), _safe_float(quotes.get('best_ask'))


# CONFIRMED-TICK GUARD: Delta's own WS feed occasionally emits a single spurious
# mark_price/best_bid/best_ask (confirmed against real screenshots to self-correct
# one tick later — a thin-liquidity option's orderbook/mark-price recompute glitching
# momentarily), and delta_exchange_ws.py's _on_message caches whatever it receives
# with zero validation (no bounds/outlier check). Since get_delta_option_quote_price
# below is THE price SL/Target checks compare against (execution_socket.py's
# _resolve_quote_first_option_price), one bad tick was enough to fire a false SL/
# Target hit that the very next tick would have shown was wrong — same failure mode
# already solved for NSE spot/prev_close staleness via _LAST_GOOD_UNDERLYING_QUOTE/
# _STABLE_PREV_CLOSE (execution_socket.py), never applied to Delta until now.
#
# Rule (user's explicit choice over a %-deviation-only check): never trust a single
# raw tick — a price only becomes "confirmed" once two consecutive raw ticks agree
# (within _TICK_AGREEMENT_TOLERANCE of each other), and SL/Target/PnL always read the
# last CONFIRMED price, not the latest unconfirmed candidate. A lone glitch tick won't
# match its neighbours on either side and never gets confirmed; a genuine fast move
# almost always shows two close ticks in a row since Delta pushes updates multiple
# times a second, so it confirms within one extra tick, not one extra second.
#
# Keyed by (symbol, price-series) — best_bid/best_ask/mark are three different price
# series for the same symbol (a long leg reads bid, a short leg reads ask), so they
# must never share one confirmation state or a bid glitch could "confirm" against an
# unrelated ask tick and vice versa.
_PENDING_RAW_TICK: dict[str, tuple[float, float]] = {}   # cache_key -> (raw_price, monotonic_ts)
_CONFIRMED_TICK_PRICE: dict[str, float] = {}             # cache_key -> last confirmed price
_TICK_AGREEMENT_TOLERANCE = 0.05  # 5% — tune here if real fast moves take too long to confirm


def _confirm_tick(cache_key: str, raw_price: float) -> float:
    """Require raw_price to agree with the immediately-previous raw tick for this
    exact cache_key before trusting it — see the CONFIRMED-TICK GUARD comment above.
    Bootstraps on the very first tick seen for a key (nothing to compare against yet,
    so it's accepted immediately) — otherwise a brand-new leg would have no SL/Target
    price at all until its second tick."""
    if raw_price <= 0:
        return _CONFIRMED_TICK_PRICE.get(cache_key, 0.0)
    prev = _PENDING_RAW_TICK.get(cache_key)
    _PENDING_RAW_TICK[cache_key] = (raw_price, time.monotonic())
    if prev is None:
        _CONFIRMED_TICK_PRICE[cache_key] = raw_price
        return raw_price
    prev_price, _ = prev
    if prev_price > 0 and abs(raw_price - prev_price) / prev_price <= _TICK_AGREEMENT_TOLERANCE:
        _CONFIRMED_TICK_PRICE[cache_key] = raw_price
    return _CONFIRMED_TICK_PRICE.get(cache_key, raw_price)


def get_delta_option_quote_price(db, trade: dict, symbol: str, is_sell: bool | None = None) -> float:
    """
    Delta twin of live_event.get_live_option_quote_price / fast_forward_
    event._get_fast_forward_quote_price — same (db, trade, symbol) -> float
    signature (db/trade unused, kept for call-site parity with the NSE
    quote functions execution_socket._resolve_quote_first_option_price
    already dispatches to) so that function's mode-based branch can add a
    Delta case the same shape as its existing fast-forward/live ones,
    instead of a differently-shaped special case.

    Used for CURRENT price on an already-open leg (SL/Target checks and
    UPnL), not entry — resolve_live_entry_execution_payload's fast path
    above covers entry-time pricing; this is the exit-side equivalent.

    Delta's real UPnL is computed off the order-book spread, not mark price
    (see delta-exchange-pnl-calculation.txt): a SHORT leg's current price is
    best_ask (what closing it would cost), a LONG leg's is best_bid (what
    closing it would fetch). is_sell=None (caller doesn't know the leg's
    side) keeps the old mark-price-only behavior. Falls back to mark price
    whenever the relevant book side is missing/zero (thin liquidity) so a
    real number is still returned.

    The returned price is CONFIRMED, not the raw latest tick — see the
    CONFIRMED-TICK GUARD comment above _confirm_tick: a single spurious WS
    tick would otherwise be enough to fire a false SL/Target hit, so this
    only trusts a price once two consecutive raw ticks agree.
    """
    cache_key = f'{symbol}|{"ask" if is_sell else "bid" if is_sell is not None else "mark"}'
    if is_sell is not None:
        best_bid, best_ask = _get_delta_bid_ask(symbol)
        book_price = best_ask if is_sell else best_bid
        if book_price > 0:
            return _confirm_tick(cache_key, book_price)
    return _confirm_tick(cache_key, _get_delta_ltp(symbol))


def build_momentum_ltp_map(underlying: str) -> dict[str, float]:
    """
    {symbol: real per-contract ltp} for every symbol currently subscribed
    under this underlying — the Delta equivalent of broker_ticker_manager.
    ltp_map, which live_tick_dispatcher._process_one_trade_momentum builds
    once per tick for NSE trades and passes into execution_socket._process_
    momentum_pending_feature_legs as ltp_map (keyed by leg 'token', which for
    a Delta leg IS its symbol — see resolve_live_pending_entry_snapshot's
    token comment). Thin wrapper so callers don't need to reach into
    delta_ticker_manager directly.
    """
    from features.delta_exchange_ws import delta_ticker_manager
    return delta_ticker_manager.get_ltp_map(underlying)


def get_spot_price(underlying: str) -> float:
    """Live perpetual (BTCUSD/ETHUSD) mark price — the Delta equivalent of a
    spot/index price for momentum's index_spot_doc (see live_tick_dispatcher.
    _process_one_trade_momentum's kite_spot lookup for the NSE shape this
    mirrors)."""
    from features.delta_exchange_ws import delta_ticker_manager
    ticker = delta_ticker_manager.get_ticker(f'{str(underlying or "").strip().upper()}USD')
    return _safe_float((ticker or {}).get('mark_price'))


def resolve_live_pending_entry_snapshot(
    db,
    trade: dict,
    leg_cfg: dict,
    *,
    now_ts: str,
) -> dict:
    """Delta twin of live_event.resolve_live_pending_entry_snapshot — same
    return-dict contract: {spot_at_queue, live_spot_price, atm_price, strike,
    expiry_date, token, symbol, ltp}."""
    underlying = normalize_crypto_underlying(
        (trade.get('strategy') or {}).get('Ticker')
        or (trade.get('config') or {}).get('Ticker')
        or trade.get('ticker')
        or ''
    )
    if not underlying:
        return {}

    contract_cfg = leg_cfg.get('ContractType') or {}
    option_raw = str(contract_cfg.get('Option') or leg_cfg.get('InstrumentKind') or '')
    option_type = (option_raw.split('.')[-1] if '.' in option_raw else option_raw).upper()
    entry_kind = str(
        contract_cfg.get('EntryType')
        or leg_cfg.get('EntryType')
        or leg_cfg.get('entry_kind')
        or 'EntryType.ATM'
    )
    strike_param = str(
        contract_cfg.get('StrikeParameter')
        or leg_cfg.get('StrikeParameter')
        or 'StrikeType.ATM'
    )
    position_str = str(leg_cfg.get('PositionType') or leg_cfg.get('position') or '')
    expiry_kind = str(
        contract_cfg.get('Expiry')
        or leg_cfg.get('ExpiryKind')
        or leg_cfg.get('expiry_kind')
        or 'ExpiryType.Today'
    )

    # Delta only lists individual calendar-date contracts (no separate
    # weekly/monthly product like NSE) — _get_delta_chain's own default
    # (expiries[0]) is always the single nearest date, so without this a
    # leg configured Weekly/Monthly would silently get today's expiry
    # instead. resolve_delta_expiry picks the right listed date for
    # whatever ExpiryKind this leg actually asked for.
    #
    # PERF FIX: this used to call delta_exchange_client.list_expiries()
    # directly — that function has ZERO caching, hitting Delta's REST
    # /v2/products endpoint on EVERY call, on every momentum/pending-entry
    # tick check. delta_ticker_manager.get_expiries() is the CACHED wrapper
    # (same 30s TTL ensure_subscribed() itself uses) — same data, zero REST
    # calls once warm.
    _t0 = time.time()
    from features.delta_exchange_client import resolve_delta_expiry
    from features.delta_exchange_ws import delta_ticker_manager
    trade_date = str(now_ts or '')[:10]
    available_expiries = delta_ticker_manager.get_expiries(underlying)
    resolved_expiry = resolve_delta_expiry(trade_date, expiry_kind, available_expiries) if available_expiries else ''

    chain = _get_delta_chain(underlying, resolved_expiry or '')
    if not chain or not chain.get('chain', {}).get(option_type):
        print(f"[STRIKE SELECT] leg={leg_cfg.get('id')} underlying={underlying} "
              f"FAILED=no_chain expiry={resolved_expiry} took={(time.time()-_t0)*1000:.0f}ms", flush=True)
        return {}

    spot_price = _safe_float(chain.get('spot_price'))
    if spot_price <= 0:
        print(f"[STRIKE SELECT] leg={leg_cfg.get('id')} underlying={underlying} "
              f"FAILED=no_spot_price took={(time.time()-_t0)*1000:.0f}ms", flush=True)
        return {}
    atm_strike = _safe_float(chain.get('atm_strike')) or spot_price
    strike_interval = _safe_float(chain.get('strike_interval')) or 1.0

    from features.live_option_chain import select_strike_live
    sel = select_strike_live(
        chain['chain'], entry_kind, strike_param, option_type, position_str,
        spot_price, underlying, str(leg_cfg.get('id') or ''),
        atm_step_override=int(round(strike_interval)) if strike_interval else None,
        atm_strike_override=atm_strike,
    )
    if not sel:
        print(f"[STRIKE SELECT] leg={leg_cfg.get('id')} underlying={underlying} "
              f"FAILED=strike_select spot={spot_price} entry_kind={entry_kind} "
              f"took={(time.time()-_t0)*1000:.0f}ms", flush=True)
        return {}

    symbol = str(sel.get('symbol') or '')
    print(f"[STRIKE SELECT] leg={leg_cfg.get('id')} underlying={underlying} "
          f"symbol={symbol} strike={sel.get('strike')} type={option_type} "
          f"price={sel.get('mark_raw') or sel.get('ltp')} spot={spot_price} "
          f"expiry={resolved_expiry} took={(time.time()-_t0)*1000:.0f}ms", flush=True)
    return {
        'spot_at_queue': spot_price,
        'live_spot_price': spot_price,
        'atm_price': atm_strike,
        'strike': sel.get('strike'),
        'expiry_date': chain.get('expiry') or '',
        # Delta has no separate numeric-token concept — symbol IS the real identity,
        # but 'token' is also the generic lookup key several downstream consumers use
        # (e.g. execution_socket._process_momentum_pending_feature_legs' ltp_map[token]
        # lookup) — mirroring symbol here, not leaving it empty, is what makes that
        # existing mechanism work transparently for a Delta leg too, as long as this
        # module's own ltp_map (see _run_momentum_for_delta) is built with the same key.
        'token': symbol,
        'symbol': symbol,
        # Points (mark_raw), not the contract_value-scaled 'ltp' — this becomes
        # entry_trade.price downstream. See _get_delta_ltp's matching comment
        # for why every other Delta price read moved to the same convention.
        'ltp': _safe_float(sel.get('mark_raw')) or _safe_float(sel.get('ltp')),
    }


def resolve_live_entry_execution_payload(
    db,
    trade: dict,
    leg: dict,
    *,
    now_ts: str,
) -> dict:
    """Delta twin of live_event.resolve_live_entry_execution_payload — same
    return-dict contract: {spot_price, strike, expiry_date, token, symbol,
    entry_price, current_option_price, entry_price_source, ltp, atm_price}."""
    leg_symbol = str(leg.get('symbol') or '').strip()
    leg_strike = leg.get('strike')
    leg_expiry = str(leg.get('expiry_date') or '').strip()
    if ' ' in leg_expiry:
        leg_expiry = leg_expiry[:10]

    # Fast path: contract already fully resolved (leg carries its own symbol from a
    # prior snapshot) — read live price directly, skip chain/strike re-resolution.
    # Delta's equivalent of live_event's leg_token.isdigit() fast-path check, keyed
    # on symbol (Delta's real identity) instead of a numeric token.
    if leg_symbol and leg_strike not in (None, '') and leg_expiry:
        ltp = _get_delta_ltp(leg_symbol)
        underlying = normalize_crypto_underlying(
            (trade.get('strategy') or {}).get('Ticker')
            or (trade.get('config') or {}).get('Ticker')
            or trade.get('ticker') or ''
        )
        spot_price = 0.0
        if underlying:
            from features.delta_exchange_client import _parse_option_symbol as _pos, DELTA_SPOT_INDEX_SYMBOL  # noqa: F401
            from features.delta_exchange_ws import delta_ticker_manager
            spot_ticker = delta_ticker_manager.get_ticker(f'{underlying}USD')
            if spot_ticker:
                spot_price = _safe_float(spot_ticker.get('mark_price'))
        return {
            'spot_price': spot_price,
            'strike': leg_strike,
            'expiry_date': leg_expiry,
            'token': leg_symbol,  # see resolve_live_pending_entry_snapshot's token comment
            'symbol': leg_symbol,
            'entry_price': ltp,
            'current_option_price': ltp,
            'entry_price_source': 'delta_live' if ltp > 0 else 'unresolved',
            'ltp': ltp,
            'atm_price': 0,
        }

    contract_cfg = {
        'id': str(leg.get('id') or ''),
        'ContractType': {
            'Option': str(leg.get('option') or leg.get('InstrumentKind') or ''),
            'EntryType': str(leg.get('entry_kind') or leg.get('EntryType') or 'EntryType.ATM'),
            'StrikeParameter': str(leg.get('strike_parameter') or leg.get('StrikeParameter') or 'StrikeType.ATM'),
        },
        'InstrumentKind': str(leg.get('option') or leg.get('InstrumentKind') or ''),
        'PositionType': str(leg.get('position') or ''),
    }
    snapshot = resolve_live_pending_entry_snapshot(db, trade, contract_cfg, now_ts=now_ts) or {}
    entry_price = _safe_float(snapshot.get('ltp'))
    resolved_symbol = str(snapshot.get('symbol') or leg.get('symbol') or '').strip()
    return {
        'spot_price': _safe_float(snapshot.get('spot_at_queue') or snapshot.get('live_spot_price') or leg.get('spot_at_queue')),
        'strike': snapshot.get('strike') if snapshot.get('strike') not in (None, '') else leg.get('strike'),
        'expiry_date': str(snapshot.get('expiry_date') or leg.get('expiry_date') or '').strip(),
        'token': resolved_symbol,  # see resolve_live_pending_entry_snapshot's token comment
        'symbol': resolved_symbol,
        'entry_price': entry_price,
        'current_option_price': entry_price,
        'entry_price_source': 'delta_live' if entry_price > 0 else 'unresolved',
        'ltp': entry_price,
        'atm_price': snapshot.get('atm_price'),
    }


__all__ = [
    'get_delta_option_quote_price',
    'build_momentum_ltp_map',
    'get_spot_price',
    'resolve_live_pending_entry_snapshot',
    'resolve_live_entry_execution_payload',
]
