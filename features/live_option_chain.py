"""
live_option_chain.py
────────────────────
Fetch the full live option chain (CE + PE) from Kite before taking entry.
Used for ALL entry types in forward/live activation mode.

Before any leg entry the caller fetches both sides, prints the combined table,
then calls select_strike_live() to pick the correct strike for any entry type.

Public API
──────────
  fetch_full_chain(db, underlying, expiry, spot_price, leg_id='')
    → {'CE': [rows], 'PE': [rows]}
    Each row: {strike, ltp, iv, delta, gamma, theta, vega, oi, token, symbol,
               bid, ask, oi_change_pct, ltp_change_pct}
    (bid/ask/oi_change_pct/ltp_change_pct are Dhan-only for now — 0 on Kite.)

  select_strike_live(chain, entry_kind, strike_param_raw, option_type,
                     position, spot_price, underlying, leg_id='')
    → {'strike', 'ltp', 'token', 'symbol', 'meta'} | None
"""

from __future__ import annotations

import ast
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any

from features.debug_flags import entry_print

log = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))

# ── module-level TTL cache shared across all callers ──────────────────────────
# Prevents duplicate Kite REST calls when _handle_entry_leg and
# process_momentum_pending_legs both run for the same leg in the same tick.
_CHAIN_CACHE: dict[tuple, tuple[dict, float]] = {}
_CHAIN_TTL_SECONDS = 2.0

# Previous trading day's final {close, oi} per option token — from
# option_chain_historical_data (the same backfill collection the paper-trade
# backtest replay reads), used to compute oi_change_pct/ltp_change_pct the
# same way live_greeks_chain_socket.py's _resolve_previous_close computes the
# underlying's change_pct. Cached generously (5 min) since yesterday's close
# never changes intraday — this only needs to be re-read once per session,
# not on every 2s chain refresh.
_BASELINE_CACHE: dict[tuple, tuple[dict, float]] = {}
_BASELINE_TTL_SECONDS = 300.0


def _baseline_key(strike: float, option_type: str) -> str:
    return f'{strike:g}|{option_type}'


def _resolve_previous_day_baseline(db, underlying: str, expiry: str) -> dict[str, dict]:
    """
    Keyed by (strike, option_type) — NOT token. active_option_tokens (live)
    stores bare broker security IDs ("44620"), while option_chain_historical_
    data (backfill) stores its own differently-formatted token ("NSE_2025110
    402072" style) for the same contract; joining on token silently matches
    nothing and every oi_change_pct/ltp_change_pct-from-baseline came back 0.
    strike+type are the one identifier both collections agree on for the
    same (underlying, expiry) contract.
    """
    cache_key = (underlying, expiry)
    cached = _BASELINE_CACHE.get(cache_key)
    if cached and (time.perf_counter() - cached[1]) < _BASELINE_TTL_SECONDS:
        return cached[0]

    today = datetime.now(IST).strftime('%Y-%m-%d')
    day_start = f'{today}T00:00:00'
    baseline: dict[str, dict] = {}
    try:
        pipeline = [
            {'$match': {
                'underlying': underlying,
                'expiry': expiry,
                'timestamp': {'$lt': day_start},
            }},
            {'$sort': {'timestamp': -1}},
            {'$group': {
                '_id': {'strike': '$strike', 'type': '$type'},
                'close': {'$first': '$close'},
                'oi': {'$first': '$oi'},
            }},
        ]
        for row in db['option_chain_historical_data'].aggregate(pipeline):
            _id = row['_id']
            key = _baseline_key(_safe_float(_id.get('strike')), str(_id.get('type') or ''))
            baseline[key] = {
                'close': _safe_float(row.get('close')),
                'oi': int(row.get('oi') or 0),
            }
    except Exception as exc:
        log.warning('[CHAIN BASELINE] underlying=%s expiry=%s error: %s', underlying, expiry, exc)

    _BASELINE_CACHE[cache_key] = (baseline, time.perf_counter())
    return baseline


# Per-process "first tick seen today" snapshot, used only when the DB has no
# prior-day row for a contract (e.g. a freshly-listed weekly expiry, or a
# backfill gap). Without this, oi_change_pct/ltp_change_pct sit at 0 all day
# for any contract the backfill hasn't caught up on yet, even though the live
# feed itself is moving tick to tick. Resets automatically at day rollover
# since the cache key includes today's date.
_INTRADAY_BASELINE: dict[tuple, dict[str, dict]] = {}


def _intraday_fallback_baseline(underlying: str, expiry: str, key: str, close: float, oi: int) -> dict:
    today = datetime.now(IST).strftime('%Y-%m-%d')
    day_map = _INTRADAY_BASELINE.setdefault((underlying, expiry, today), {})
    seen = day_map.get(key)
    if seen is None:
        seen = {'close': close, 'oi': oi}
        day_map[key] = seen
    return seen

# ── in-flight deduplication ───────────────────────────────────────────────────
# When two threads request the same (underlying, expiry) simultaneously, only the
# first thread fetches from Kite; the second waits for the first's result.
_CHAIN_FETCHING: dict[tuple, threading.Event] = {}
_CHAIN_MUTEX = threading.Lock()
_FIRST_FULL_CHAIN_PRINTED: set[tuple[str, str]] = set()


def _cache_get(key: tuple) -> dict | None:
    entry = _CHAIN_CACHE.get(key)
    if entry and (time.perf_counter() - entry[1]) < _CHAIN_TTL_SECONDS:
        return entry[0]
    return None


def _cache_set(key: tuple, chain: dict) -> None:
    _CHAIN_CACHE[key] = (chain, time.perf_counter())


# ── re-use BS helpers and broker credential helper from broker_gateway ─────────
def _bs():
    from features.broker_gateway import get_bs_helpers, get_broker_credentials_from_db  # type: ignore
    _calc_iv, _calc_greeks, _time_to_expiry, _RISK_FREE_RATE, _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD = get_bs_helpers()
    return (
        _calc_iv,
        _calc_greeks,
        _time_to_expiry,
        get_broker_credentials_from_db,   # same signature as _get_kite_credentials(db)
        _RISK_FREE_RATE,
        _DIVIDEND_YIELDS,
        _DEFAULT_DIVIDEND_YIELD,
    )


def _safe_float(v: Any, default: float = 0.0) -> float:
    try:
        return float(v) if v is not None else default
    except (TypeError, ValueError):
        return default


def _parse_sp(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and '{' in raw:
        try:
            return ast.literal_eval(raw)
        except Exception:
            pass
    return {}


def _is_sell(position: str) -> bool:
    return 'sell' in str(position or '').lower()


_STRIKE_STEP_MAP = {
    'NIFTY': 50, 'BANKNIFTY': 100, 'FINNIFTY': 50,
    'MIDCPNIFTY': 25, 'SENSEX': 100, 'BANKEX': 100,
}

def _atm_step(underlying: str) -> int:
    return _STRIKE_STEP_MAP.get(str(underlying or '').strip().upper(), 100)


def _atm_from_spot(spot: float, underlying: str) -> int:
    step = _atm_step(underlying)
    return int(round(spot / step) * step)


def _find_atm_row(rows: list[dict], atm_strike: float) -> dict:
    """Return the row whose strike is closest to atm_strike.

    Prefers rows with a resolved (non-zero) LTP — the literal nearest-strike
    token can briefly come back unpriced (Dhan REST rate-gate miss, WS not
    yet ticked, stale >5min tick), and picking it anyway wrongly zeroes/
    deflates the straddle for PremiumCloseToStraddle / StraddlePrice /
    SyntheticFuture strike selection. Falls back to the full pool if no row
    has a valid LTP at all (matches _row_for_strike's pattern below).
    """
    if not rows:
        return {}
    valid = [r for r in rows if _safe_float(r.get('ltp')) > 0]
    pool = valid if valid else rows
    return min(pool, key=lambda r: abs(_safe_float(r.get('strike')) - atm_strike))


def _mid_price(row: dict) -> float:
    """
    Fallback fair-value estimate when a row's ltp is 0 — most often a
    contract with zero OI/volume so far today, whose last_price the chain
    builder deliberately zeroed out (Dhan returns nonsensical last_price
    for such contracts — verified against real SENSEX far-strike REST
    responses). bid/ask come from the same quote's depth block, a separate
    signal not subject to that garbage-last_price bug, so their midpoint is
    a safe stand-in for straddle-premium math instead of failing outright
    on illiquid legs (routinely the case for SENSEX/BANKEX vs NIFTY).
    """
    bid = _safe_float(row.get('bid'))
    ask = _safe_float(row.get('ask'))
    if bid > 0 and ask > 0:
        return round((bid + ask) / 2, 2)
    return 0.0


def _get_kite_rest_client(db) -> Any | None:
    """Return a configured broker REST client using the shared credential path."""
    try:
        from features.broker_gateway import get_broker_rest_client  # type: ignore
        return get_broker_rest_client(db)
    except Exception:
        return None


def _resolve_chain_reference_spot(
    rows_by_side: dict[str, dict[float, dict]],
    spot_price: float,
    T: float,
    r: float,
    q: float,
) -> float:
    """Mirror the live API reference-spot logic for identical chain pricing."""
    if spot_price <= 0:
        return 0.0

    ce_by_strike = rows_by_side.get('CE') or {}
    pe_by_strike = rows_by_side.get('PE') or {}
    common_strikes = [
        strike
        for strike in set(ce_by_strike) & set(pe_by_strike)
        if _safe_float((ce_by_strike.get(strike) or {}).get('ltp')) > 0
        and _safe_float((pe_by_strike.get(strike) or {}).get('ltp')) > 0
    ]
    if not common_strikes:
        return spot_price

    atm_strike = min(common_strikes, key=lambda strike: abs(strike - spot_price))
    ce_ltp = _safe_float((ce_by_strike.get(atm_strike) or {}).get('ltp'))
    pe_ltp = _safe_float((pe_by_strike.get(atm_strike) or {}).get('ltp'))
    synthetic_future = atm_strike + ce_ltp - pe_ltp
    if synthetic_future <= 0:
        return spot_price
    return synthetic_future * math.exp(-(r - q) * max(T, 0.0))


# ── fetch full chain from Kite ────────────────────────────────────────────────

def fetch_full_chain(
    db,
    underlying: str,
    expiry: str,
    spot_price: float,
    leg_id: str = '',
    strike_window: int = 0,
    compute_greeks: bool = True,
    handicap_ms: float = 0.0,
) -> dict[str, list[dict]]:
    """
    Fetch strikes for the expiry from Kite/Dhan (both CE and PE). Computes
    Black-Scholes IV + Greeks for each row. Returns {'CE': [rows], 'PE': [rows]}.

    compute_greeks: True (default) = unchanged behavior for every existing
    caller (trade execution via select_strike_live, IV scanning, etc. —
    these need real iv/delta/gamma/theta/vega, never pass False). False =
    skip the Black-Scholes IV bisection + Greeks solve entirely, every row
    gets iv/delta/gamma/theta/vega = 0 — for the UI-only broadcast path
    (live_greeks_chain_socket.py, 2026-08-26) where the frontend now computes
    its own Greeks and the backend recompute for every strike every 2s was
    pure wasted CPU. Part of the cache key so a False-computed (zeroed)
    result can never be served to a True caller, or vice versa.

    strike_window: 0 (default) = every strike, unchanged behavior for every
    existing caller (trade execution, IV scanning, etc. — these need the real
    full chain, never pass this). >0 = only the N strikes nearest spot on each
    side of CE/PE — for UI chain views (live_greeks_chain_socket.py), where a
    user is looking at maybe 20-30 strikes around ATM at a time, fetching
    quotes+depth for every strike in the expiry (worst case: a monthly index
    expiry with 100+ strikes, all cold — never mind an F&O stock's whole
    listed range) was paying Dhan's shared REST rate gate for rows nobody
    was going to see, which is what made a cold/far-month expiry take
    seconds-to-never instead of the ~50ms a broker's own chain view manages
    (they're not rate-limiting themselves against their own feed).

    Results are cached for 2 seconds so multiple code paths in the same tick
    share one REST call instead of each fetching independently. strike_window
    is part of the cache key — a windowed result must never satisfy a caller
    that asked for (or previously got) the full chain, and vice versa.
    """
    _cache_key = (underlying, expiry, strike_window, compute_greeks)
    _fc_t0 = time.perf_counter()

    # Fast path: valid cache hit (no lock needed for read)
    _cached = _cache_get(_cache_key)
    if _cached is not None:
        # print(f'[CHAIN-TIMING] {underlying}|{expiry} fetch_full_chain cache HIT: '
              # f'{(time.perf_counter() - _fc_t0) * 1000:.1f}ms', flush=True)
        return _cached

    # Serialize concurrent fetches for the same (underlying, expiry) key.
    with _CHAIN_MUTEX:
        # Re-check under lock — another thread may have just populated the cache.
        _cached = _cache_get(_cache_key)
        if _cached is not None:
            return _cached
        if _cache_key in _CHAIN_FETCHING:
            _wait_ev = _CHAIN_FETCHING[_cache_key]
            _is_fetcher = False
        else:
            _wait_ev = threading.Event()
            _CHAIN_FETCHING[_cache_key] = _wait_ev
            _is_fetcher = True

    if not _is_fetcher:
        _wait_ev.wait(timeout=10.0)
        _cached = _cache_get(_cache_key)
        # print(f'[CHAIN-TIMING] {underlying}|{expiry} fetch_full_chain WAITED on another '
              # f'in-flight fetch: {(time.perf_counter() - _fc_t0) * 1000:.1f}ms', flush=True)
        if _cached is not None:
            return _cached
        return {'CE': [], 'PE': []}

    # print(f'[CHAIN-TIMING] {underlying}|{expiry} fetch_full_chain cache MISS — strike_window={strike_window} '
          # f'(0 = full/unwindowed chain, every strike pays the Dhan rate gate)', flush=True)
    # We are the fetcher — route to correct broker.
    _broker = '?'
    try:
        try:
            from features.broker_gateway import _active_broker  # type: ignore
            _broker = _active_broker()
        except Exception:
            _broker = 'kite'

        if _broker == 'dhan':
            try:
                return _fetch_full_chain_from_dhan(db, underlying, expiry, spot_price, leg_id, strike_window, compute_greeks, handicap_ms)
            except Exception as exc:
                log.warning('[DHAN CHAIN] leg=%s chain fetch error underlying=%s expiry=%s: %s',
                            leg_id, underlying, expiry, exc)
                return {'CE': [], 'PE': []}

        return _fetch_full_chain_from_kite(
            db, underlying, expiry, spot_price, leg_id, strike_window, compute_greeks,
        )
    finally:
        # print(f'[CHAIN-TIMING] {underlying}|{expiry} fetch_full_chain TOTAL (broker={_broker}): '
              # f'{(time.perf_counter() - _fc_t0) * 1000:.1f}ms', flush=True)
        with _CHAIN_MUTEX:
            _CHAIN_FETCHING.pop(_cache_key, None)
        _wait_ev.set()


def _fetch_full_chain_from_dhan(
    db,
    underlying: str,
    expiry: str,
    spot_price: float,
    leg_id: str,
    strike_window: int = 0,
    compute_greeks: bool = True,
    handicap_ms: float = 0.0,
) -> dict[str, list[dict]]:
    """
    Fetch option chain for Dhan broker.
    LTPs come from:
      1. dhan_ticker_manager.ltp_map (WebSocket, fastest)
      2. Dhan REST POST /v2/marketfeed/ltp (fallback when WS data absent)
    Spot comes from broker_ticker_manager.spot_map.
    Contracts come from active_option_tokens (broker=dhan).

    strike_window: see fetch_full_chain's docstring — trims `contracts` down to
    the N strikes nearest spot on each side BEFORE the REST quote+depth fetch
    below, so a cold/wide expiry only pays Dhan's rate gate for the strikes a
    chain view is actually about to show.

    compute_greeks: see fetch_full_chain's docstring.
    """
    _cache_key = (underlying, expiry, strike_window, compute_greeks)
    # [CHAIN-TIMING] sub-step breakdown for the Dhan path — this is the part that
    # actually pays Mongo queries + Dhan's shared REST rate gate. Diagnostic-only.
    _dt0 = time.perf_counter()

    def _dlap(label: str, _t_prev: list[float] = [_dt0]) -> None:
        now = time.perf_counter()
        # print(f'[CHAIN-TIMING]   {underlying}|{expiry} dhan.{label}: {(now - _t_prev[0]) * 1000:.1f}ms', flush=True)
        _t_prev[0] = now

    (
        _calc_iv, _calc_greeks, _time_to_expiry,
        _get_kite_credentials, _RISK_FREE_RATE, _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD,
    ) = _bs()

    # ── 1. Spot price ──────────────────────────────────────────────────────────
    try:
        from features.broker_gateway import broker_ticker_manager as _btm  # type: ignore
        ws_spot = float(_btm.spot_map.get(underlying) or 0)
        if ws_spot > 0:
            spot_price = ws_spot
    except Exception:
        pass
    _dlap('resolve_ws_spot')

    # ── 2. Contracts from active_option_tokens (broker=dhan) ──────────────────
    # Sourced from the once-a-day in-memory snapshot (active_option_tokens only
    # changes on the 09:00 IST daily re-seed) instead of a fresh Mongo query on
    # every chain fetch — verified byte-identical against the direct query
    # across 3000+ live docs before switching (see active_option_tokens_cache.py).
    contracts: list[dict] = []
    print(f'[DEBUG TRACE] fetch_full_chain leg={leg_id} underlying={underlying} expiry={expiry} '
          f'spot_price={spot_price} strike_window={strike_window} compute_greeks={compute_greeks}', flush=True)
    try:
        from features.active_option_tokens_cache import get_contracts as _get_cached_contracts  # type: ignore
        contracts = _get_cached_contracts(
            db, str(underlying or '').strip().upper(), str(expiry or "").strip()[:10], broker='dhan',
        )
    except Exception as exc:
        print(f'[DEBUG TRACE] leg={leg_id} active_option_tokens_cache EXCEPTION: {exc}', flush=True)
        log.warning('[DHAN CHAIN] leg=%s active_option_tokens error: %s', leg_id, exc)
    _dlap(f'mongo_contracts_query (found {len(contracts)})')
    print(f'[DEBUG TRACE] leg={leg_id} contracts from active_option_tokens count={len(contracts)}', flush=True)

    if not contracts:
        print(f'[DEBUG TRACE] leg={leg_id} NO CONTRACTS underlying={underlying} expiry={expiry} — returning empty chain', flush=True)
        log.warning('[DHAN CHAIN] leg=%s no contracts found underlying=%s expiry=%s',
                    leg_id, underlying, expiry)
        return {'CE': [], 'PE': []}

    # strike_window: keep only the N distinct strikes nearest spot on each side, per
    # option_type (CE/PE tracked separately since a stock's listed strikes can be
    # asymmetric around spot) — before the expensive quote+depth fetch below, not after,
    # so the rate-limited REST call itself gets smaller, not just the response.
    if strike_window > 0 and spot_price > 0:
        by_side: dict[str, list[float]] = {}
        for c in contracts:
            side = str(c.get('option_type') or '').upper()
            strike = float(c.get('strike') or 0)
            if strike > 0:
                by_side.setdefault(side, []).append(strike)
        keep_strikes: dict[str, set[float]] = {}
        for side, strikes in by_side.items():
            uniq = sorted(set(strikes))
            nearest_idx = min(range(len(uniq)), key=lambda i: abs(uniq[i] - spot_price))
            lo = max(0, nearest_idx - strike_window)
            hi = min(len(uniq), nearest_idx + strike_window + 1)
            keep_strikes[side] = set(uniq[lo:hi])
        contracts = [
            c for c in contracts
            if float(c.get('strike') or 0) in keep_strikes.get(str(c.get('option_type') or '').upper(), set())
        ]

    ce_count = sum(1 for c in contracts if str(c.get('option_type') or '').upper() == 'CE')
    pe_count = sum(1 for c in contracts if str(c.get('option_type') or '').upper() == 'PE')
    _dlap(f'strike_window_filter (CE={ce_count} PE={pe_count} strike_window={strike_window})')
    # [DHAN CHAIN] underlying/expiry print suppressed

    # ── 3. LTP + OI via broker_gateway (WS first, REST /marketfeed/quote fallback) ──
    all_tok_ids = [str(c.get('token') or c.get('tokens') or '').strip() for c in contracts]
    all_tok_ids = [t for t in all_tok_ids if t]
    ws_segments = {
        str(c.get('token') or c.get('tokens') or '').strip(): str(c.get('ws_segment') or 'NSE_FNO')
        for c in contracts if c.get('token') or c.get('tokens')
    }

    # Warm the WHOLE chain on the dedicated chain-feed connection (not just the
    # strike this leg eventually picks) so the next delta/premium scan for this
    # underlying+expiry — this tick, or any later one — reads fresh LTP straight
    # from ltp_map instead of hitting the REST fallback for cold strikes. No-op
    # after the first call for a given chain (already-subscribed tokens are
    # filtered inside warm_chain_tokens). Isolated connection — never adds
    # latency to the live trade-execution tick path.
    try:
        # Via the proxy, NOT a direct dhan_ticker_manager import — in
        # central-tick mode (algo.trade/algo.simulator) this routes to
        # CentralTickClient.warm_chain_tokens(), which forwards to algo.
        # websocket's real chain-feed pool over HTTP. A direct import here
        # would silently warm nothing in those processes (their own local
        # dhan_ticker_manager is never started, so it has no credentials).
        from features.broker_gateway import broker_ticker_manager as _btm_warm  # type: ignore
        _by_segment: dict[str, list[str]] = {}
        for _tid in all_tok_ids:
            _by_segment.setdefault(ws_segments.get(_tid, 'NSE_FNO'), []).append(_tid)
        for _seg, _ids in _by_segment.items():
            _btm_warm.warm_chain_tokens(_ids, _seg)
    except Exception as exc:
        log.warning('[DHAN CHAIN] leg=%s chain warm error: %s', leg_id, exc)
    _dlap(f'warm_chain_tokens ({len(all_tok_ids)} tokens)')

    # ── 3a/3c. Quotes (LTP) and WS depth are independent lookups — run them
    # concurrently instead of stacking their round trips. (The REST depth
    # fallback still depends on which tokens WS depth missed, so it stays
    # sequential, right after.)
    from features.broker_gateway import get_broker_rest_quotes, get_broker_ws_depth, get_broker_rest_depth  # type: ignore

    print(f'[DEBUG TRACE] leg={leg_id} calling get_broker_rest_quotes for {len(all_tok_ids)} tokens '
          f'segments={sorted(set(ws_segments.values()))}', flush=True)
    broker_quotes: dict[str, dict] = {}
    broker_depth: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=2) as _pool:
        _fut_quotes = _pool.submit(get_broker_rest_quotes, all_tok_ids, db._db, ws_segments, handicap_ms)
        _fut_depth = _pool.submit(get_broker_ws_depth, all_tok_ids)
        try:
            broker_quotes = _fut_quotes.result()
        except Exception as exc:
            print(f'[DEBUG TRACE] leg={leg_id} get_broker_rest_quotes EXCEPTION: {exc}', flush=True)
            log.warning('[DHAN CHAIN] leg=%s broker_quotes error: %s', leg_id, exc)
        try:
            broker_depth = _fut_depth.result()
        except Exception as exc:
            print(f'[DEBUG TRACE] leg={leg_id} get_broker_ws_depth EXCEPTION: {exc}', flush=True)
            log.warning('[DHAN CHAIN] leg=%s broker_ws_depth error: %s', leg_id, exc)
    ltp_count = sum(1 for v in broker_quotes.values() if v.get('ltp', 0) > 0)
    _dlap(f'get_broker_rest_quotes + get_broker_ws_depth in parallel (ltp resolved for {ltp_count}/{len(all_tok_ids)})')
    print(f'[DEBUG TRACE] leg={leg_id} broker_quotes returned {len(broker_quotes)} entries, '
          f'ltp>0 for {ltp_count}/{len(all_tok_ids)}', flush=True)

    # ── 3c continued. REST depth fallback for whatever WS depth missed ────────
    # (a chain opened this instant, before its first Full packet arrived) —
    # the previous-day baseline is a once-per-session Mongo read (long-TTL
    # cached in this module), unrelated to either.
    _missing_depth: list[str] = [t for t in all_tok_ids if t not in broker_depth]
    try:
        if _missing_depth:
            broker_depth.update(get_broker_rest_depth(_missing_depth, db._db, ws_segments, handicap_ms))
    except Exception as exc:
        log.warning('[DHAN CHAIN] leg=%s broker_depth error: %s', leg_id, exc)
    _dlap(f'broker_depth (ws_hit={len(broker_depth) - len(_missing_depth)}, rest_fallback={len(_missing_depth)})')
    baseline = _resolve_previous_day_baseline(db._db, str(underlying or '').strip().upper(), expiry)
    _dlap('resolve_previous_day_baseline')

    # ── 3b. Commodity fallback: options-on-futures have no index "spot" ──────
    # (no market_feed_tokens "spot" entry for MCX underlyings), so spot_map
    # lookup in step 1 stays 0 for them. Use the corresponding FUTCOM
    # contract's LTP instead — FUT contracts are bi-monthly but options are
    # ~monthly, so they never share an exact expiry; query separately for the
    # nearest FUT expiring on/after this option's expiry (the future this
    # option actually settles against), not an exact-date match. Without
    # this, every commodity option would show ltp but iv/delta/etc. all
    # zeroed out (see the "ltp > 0 and spot_price > 0" gate below).
    if spot_price <= 0:
        try:
            tok_col = db._db['active_option_tokens']
            _fut_doc = tok_col.find_one(
                {
                    'broker': 'dhan', 'instrument': str(underlying or '').strip().upper(), 'option_type': 'FUT',
                    'expiry': {'$gte': str(expiry or '').strip()[:10]},
                },
                {'_id': 0, 'token': 1, 'tokens': 1, 'ws_segment': 1},
                sort=[('expiry', 1)],
            )
            if _fut_doc:
                _fut_tok = str(_fut_doc.get('token') or _fut_doc.get('tokens') or '').strip()
                if _fut_tok:
                    from features.broker_gateway import get_broker_rest_quotes as _get_fut_quote  # type: ignore
                    _fut_quotes = _get_fut_quote([_fut_tok], db._db, {_fut_tok: str(_fut_doc.get('ws_segment') or 'MCX_COMM')}, handicap_ms)
                    _fut_ltp = _safe_float((_fut_quotes.get(_fut_tok) or {}).get('ltp'))
                    if _fut_ltp > 0:
                        spot_price = _fut_ltp
                        pass  # [DHAN CHAIN] FUT spot fallback print suppressed
        except Exception as exc:
            log.warning('[DHAN CHAIN] leg=%s commodity FUT spot fallback error: %s', leg_id, exc)

    # ── 4. Build chain rows ────────────────────────────────────────────────────
    T = _time_to_expiry(expiry)
    r = _RISK_FREE_RATE
    q_yield = _DIVIDEND_YIELDS.get(str(underlying or '').strip().upper(), _DEFAULT_DIVIDEND_YIELD)

    chain: dict[str, list[dict]] = {'CE': [], 'PE': []}
    for contract in contracts:
        opt = str(contract.get('option_type') or '').strip().upper()
        if opt not in ('CE', 'PE'):
            continue
        stk = _safe_float(contract.get('strike'))
        tok = str(contract.get('token') or contract.get('tokens') or '').strip()
        sym = str(contract.get('symbol') or '').strip()
        if not stk or not tok:
            continue
        bq = broker_quotes.get(tok) or {}
        depth = broker_depth.get(tok) or {}
        base = baseline.get(_baseline_key(stk, opt)) or {}
        ltp = _safe_float(bq.get('ltp'))
        oi = int(bq.get('oi') or 0)
        if compute_greeks and ltp > 0 and spot_price > 0:
            iv = _calc_iv(ltp, spot_price, stk, T, r, opt, q_yield)
            greeks = _calc_greeks(spot_price, stk, T, r, iv, opt, q_yield)
        else:
            iv, greeks = 0.0, {'delta': 0.0, 'gamma': 0.0, 'theta': 0.0, 'vega': 0.0}
        # prev_close from today's live depth quote (Dhan's own ohlc.close) is
        # preferred over the historical backfill's close — same trading day,
        # zero backfill lag — falling back to the backfill only when the
        # depth REST call hasn't resolved this token yet (e.g. just opened).
        prev_ltp = _safe_float(depth.get('prev_close')) or _safe_float(base.get('close'))
        prev_oi = int(base.get('oi') or 0)
        if not prev_ltp and not prev_oi and ltp > 0:
            # No DB baseline for this contract (fresh expiry / backfill gap) —
            # fall back to the first live tick seen today so the % columns
            # track intraday movement instead of sitting frozen at 0.
            fallback = _intraday_fallback_baseline(str(underlying or '').strip().upper(), expiry, _baseline_key(stk, opt), ltp, oi)
            prev_ltp = fallback['close'] or prev_ltp
            prev_oi = fallback['oi'] or prev_oi
        ltp_change_pct = round((ltp - prev_ltp) / prev_ltp * 100, 2) if prev_ltp else 0.0
        oi_change_pct = round((oi - prev_oi) / prev_oi * 100, 2) if prev_oi else 0.0
        chain[opt].append({
            'strike': stk,
            'ltp':    ltp,
            'iv':     round(iv * 100, 2),
            'delta':  greeks['delta'],
            'gamma':  greeks['gamma'],
            'theta':  greeks['theta'],
            'vega':   greeks['vega'],
            'oi':     oi,
            'bid':    _safe_float(depth.get('bid')),
            'ask':    _safe_float(depth.get('ask')),
            'oi_change_pct':  oi_change_pct,
            'ltp_change_pct': ltp_change_pct,
            'volume': 0,
            'token':  tok,
            'symbol': sym,
        })

    chain['CE'].sort(key=lambda r: _safe_float(r.get('strike')))
    chain['PE'].sort(key=lambda r: _safe_float(r.get('strike')))
    _dlap(f'build_rows_iv_greeks ({len(contracts)} contracts)')

    ltp_count = sum(1 for row in chain['CE'] + chain['PE'] if row.get('ltp', 0) > 0)
    # [DHAN CHAIN] chain_built print suppressed
    # _print_combined_table suppressed
    _cache_set(_cache_key, chain)
    # print(f'[CHAIN-TIMING]   {underlying}|{expiry} dhan.TOTAL: {(time.perf_counter() - _dt0) * 1000:.1f}ms', flush=True)
    return chain


def _fetch_full_chain_from_kite(
    db,
    underlying: str,
    expiry: str,
    spot_price: float,
    leg_id: str,
    strike_window: int = 0,
    compute_greeks: bool = True,
) -> dict[str, list[dict]]:
    _cache_key = (underlying, expiry, strike_window, compute_greeks)
    (
        _calc_iv,
        _calc_greeks,
        _time_to_expiry,
        _get_kite_credentials,
        _RISK_FREE_RATE,
        _DIVIDEND_YIELDS,
        _DEFAULT_DIVIDEND_YIELD,
    ) = _bs()

    api_key, access_token = _get_kite_credentials(db)
    if not api_key or not access_token:
        log.warning('[LIVE CHAIN] leg=%s no Kite credentials', leg_id)
        return {'CE': [], 'PE': []}

    T = _time_to_expiry(expiry)
    r = _RISK_FREE_RATE
    q_yield = _DIVIDEND_YIELDS.get(str(underlying or '').strip().upper(), _DEFAULT_DIVIDEND_YIELD)

    # ── load contracts from the same source used by the live-greeks API ─────
    contracts: list[dict] = []
    try:
        tok_col = db._db['active_option_tokens']
        contracts = list(tok_col.find(
            {'instrument': str(underlying or '').strip().upper(), 'expiry': {'$regex': f'^{str(expiry or "").strip()[:10]}'}},
            {'_id': 0, 'strike': 1, 'option_type': 1, 'token': 1, 'tokens': 1, 'symbol': 1},
        ))
    except Exception as exc:
        log.warning('[LIVE CHAIN] leg=%s active_option_tokens read error: %s', leg_id, exc)

    if not contracts:
        log.warning('[LIVE CHAIN] leg=%s no contracts found underlying=%s expiry=%s',
                    leg_id, underlying, expiry)
        return {'CE': [], 'PE': []}

    # strike_window: see fetch_full_chain's docstring / the Dhan fetcher's identical block.
    if strike_window > 0 and spot_price > 0:
        by_side: dict[str, list[float]] = {}
        for c in contracts:
            side = str(c.get('option_type') or '').strip().upper()
            strike = float(c.get('strike') or 0)
            if strike > 0:
                by_side.setdefault(side, []).append(strike)
        keep_strikes: dict[str, set[float]] = {}
        for side, strikes in by_side.items():
            uniq = sorted(set(strikes))
            nearest_idx = min(range(len(uniq)), key=lambda i: abs(uniq[i] - spot_price))
            lo = max(0, nearest_idx - strike_window)
            hi = min(len(uniq), nearest_idx + strike_window + 1)
            keep_strikes[side] = set(uniq[lo:hi])
        contracts = [
            c for c in contracts
            if float(c.get('strike') or 0) in keep_strikes.get(str(c.get('option_type') or '').strip().upper(), set())
        ]

    ce_count = sum(1 for c in contracts if str(c.get('option_type') or '').strip().upper() == 'CE')
    pe_count = sum(1 for c in contracts if str(c.get('option_type') or '').strip().upper() == 'PE')
    total    = ce_count + pe_count
    # [LIVE CHAIN] Getting option chain print suppressed

    import time as _time
    _t0 = _time.perf_counter()

    kite = _get_kite_rest_client(db)
    token_to_quote: dict[str, dict] = {}
    if kite:
        try:
            index_symbols = {
                'NIFTY': 'NSE:NIFTY 50',
                'BANKNIFTY': 'NSE:NIFTY BANK',
                'FINNIFTY': 'NSE:NIFTY FIN SERVICE',
                'SENSEX': 'BSE:SENSEX',
                'MIDCPNIFTY': 'NSE:NIFTY MID SELECT',
            }
            index_sym = index_symbols.get(str(underlying or '').strip().upper(), '')
            if index_sym:
                idx_q = kite.quote([index_sym]) or {}
                rest_spot_price = _safe_float((idx_q.get(index_sym) or {}).get('last_price'))
                if rest_spot_price > 0:
                    spot_price = rest_spot_price
        except Exception as exc:
            log.warning('[LIVE CHAIN] leg=%s spot quote error: %s', leg_id, exc)

        all_tokens = [
            int(str(c.get('token') or c.get('tokens') or 0))
            for c in contracts
            if c.get('token') or c.get('tokens')
        ]
        all_tokens = [tok for tok in all_tokens if tok]
        for i in range(0, len(all_tokens), 500):
            try:
                quotes = kite.quote(all_tokens[i:i + 500]) or {}
                for _sym, quote in quotes.items():
                    token = str(quote.get('instrument_token') or '').strip()
                    if token:
                        token_to_quote[token] = quote
            except Exception as exc:
                log.warning('[LIVE CHAIN] leg=%s quote batch[%d] error: %s', leg_id, i, exc)

    _elapsed_ms = round((_time.perf_counter() - _t0) * 1000, 1)
    # [LIVE CHAIN] Got option chain print suppressed

    rows_by_side: dict[str, dict[float, dict]] = {'CE': {}, 'PE': {}}
    raw_rows: list[dict] = []
    for contract in contracts:
        opt = str(contract.get('option_type') or '').strip().upper()
        if opt not in ('CE', 'PE'):
            continue
        stk = _safe_float(contract.get('strike'))
        tok = str(contract.get('token') or contract.get('tokens') or '').strip()
        sym = str(contract.get('symbol') or '').strip()
        if not stk or not tok:
            continue
        quote = token_to_quote.get(tok) or {}
        # last_price==0 means this strike hasn't traded (yet) this session —
        # do NOT fall back to ohlc.close (yesterday's close): for options,
        # premium decays/moves enough day-to-day that using it as a stand-in
        # LTP silently feeds a stale, usually-inflated price into straddle/
        # premium strike-selection math and real order entry. Leave ltp=0 so
        # downstream selectors treat this strike as unpriced, same as the
        # Dhan chain path already does.
        ltp = _safe_float(quote.get('last_price'))
        oi = int(quote.get('oi') or 0)
        vol = int(quote.get('volume') or 0)
        row = {
            'opt': opt,
            'strike': stk,
            'ltp': ltp,
            'oi': oi,
            'volume': vol,
            'token': tok,
            'symbol': sym,
        }
        raw_rows.append(row)
        rows_by_side[opt][stk] = row

    pricing_spot = _resolve_chain_reference_spot(rows_by_side, spot_price, T, r, q_yield) or spot_price

    # ── compute Greeks per side ───────────────────────────────────────────────
    chain: dict[str, list[dict]] = {'CE': [], 'PE': []}
    for row in raw_rows:
        opt = str(row.get('opt') or '')
        stk = _safe_float(row.get('strike'))
        ltp = _safe_float(row.get('ltp'))
        if compute_greeks and pricing_spot > 0 and ltp > 0:
            iv = _calc_iv(ltp, pricing_spot, stk, T, r, opt, q_yield)
            greeks = _calc_greeks(pricing_spot, stk, T, r, iv, opt, q_yield)
        else:
            iv, greeks = 0.0, {'delta': 0.0, 'gamma': 0.0, 'theta': 0.0, 'vega': 0.0}
        chain[opt].append({
            'strike': stk,
            'ltp':    ltp,
            'iv':     round(iv * 100, 2),
            'delta':  greeks['delta'],
            'gamma':  greeks['gamma'],
            'theta':  greeks['theta'],
            'vega':   greeks['vega'],
            'oi':     int(row.get('oi') or 0),
            'bid':    0.0,
            'ask':    0.0,
            'oi_change_pct':  0.0,
            'ltp_change_pct': 0.0,
            'volume': int(row.get('volume') or 0),
            'token':  str(row.get('token') or ''),
            'symbol': str(row.get('symbol') or ''),
        })

    chain['CE'].sort(key=lambda item: _safe_float(item.get('strike')))
    chain['PE'].sort(key=lambda item: _safe_float(item.get('strike')))

    # _print_combined_table suppressed
    _cache_set(_cache_key, chain)
    return chain


# ── per-strike delta fetch for pre-entry check ───────────────────────────────

def get_live_delta_for_strike(
    db,
    underlying: str,
    expiry: str,
    strike: float,
    option_type: str,
) -> dict:
    """
    Fetch live delta for a single strike using WS ltp_map (primary) + Kite REST
    (fallback) — same pricing source as the /live-greeks-chain API.

    Returns {'delta': float, 'ltp': float, 'iv': float} or {} on failure.
    """
    (
        _calc_iv, _calc_greeks, _time_to_expiry,
        _get_kite_credentials, _RISK_FREE_RATE,
        _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD,
    ) = _bs()

    opt = str(option_type or '').strip().upper()
    und = str(underlying or '').strip().upper()
    exp = str(expiry or '').strip()[:10]
    stk = _safe_float(strike)
    if not opt or not und or not exp or not stk:
        return {}

    # ── Step 1: spot price from WS ltp_map ────────────────────────────────────
    try:
        from features.broker_gateway import get_broker_ltp_map, BROKER_INDEX_TOKENS  # type: ignore
        ltp_map: dict = get_broker_ltp_map() or {}
        idx_token = str(BROKER_INDEX_TOKENS.get(und, 0))
        spot_price = _safe_float(ltp_map.get(idx_token))
    except Exception:
        ltp_map = {}
        spot_price = 0.0

    # ── Step 2: load token for this strike from active_option_tokens ──────────
    token = ''
    symbol = ''
    try:
        tok_col = db._db['active_option_tokens']
        doc = tok_col.find_one(
            {
                'instrument': und,
                'expiry': {'$regex': f'^{exp}'},
                'option_type': opt,
                'strike': {'$in': [stk, int(stk), str(int(stk)), str(stk)]},
            },
            {'_id': 0, 'token': 1, 'tokens': 1, 'symbol': 1},
        )
        if doc:
            token = str(doc.get('token') or doc.get('tokens') or '').strip()
            symbol = str(doc.get('symbol') or '').strip()
    except Exception as exc:
        log.warning('[DELTA CHECK] active_option_tokens error: %s', exc)

    if not token:
        return {}

    # ── Step 3: ltp — WS first, Kite REST fallback ────────────────────────────
    ltp = _safe_float(ltp_map.get(token)) if ltp_map else 0.0
    if ltp <= 0:
        kite = _get_kite_rest_client(db)
        if kite:
            try:
                q = (kite.quote([int(token)]) or {})
                for _, qdata in q.items():
                    ltp = _safe_float(qdata.get('last_price'))
                    if ltp <= 0:
                        ltp = _safe_float((qdata.get('ohlc') or {}).get('close'))
                    if spot_price <= 0:
                        pass  # spot already from WS; don't override
            except Exception as exc:
                log.warning('[DELTA CHECK] kite quote error: %s', exc)

    if ltp <= 0 or spot_price <= 0:
        return {}

    # ── Step 4: Black-Scholes Greeks ──────────────────────────────────────────
    T = _time_to_expiry(exp)
    r = _RISK_FREE_RATE
    q_yield = _DIVIDEND_YIELDS.get(und, _DEFAULT_DIVIDEND_YIELD)
    try:
        iv = _calc_iv(ltp, spot_price, stk, T, r, opt, q_yield)
        greeks = _calc_greeks(spot_price, stk, T, r, iv, opt, q_yield)
    except Exception as exc:
        log.warning('[DELTA CHECK] greeks calc error: %s', exc)
        return {}

    return {
        'delta': greeks['delta'],
        'ltp': ltp,
        'iv': round(iv * 100, 2),
        'symbol': symbol,
    }


# ── print combined CE / PE table ──────────────────────────────────────────────

def _print_combined_table(
    chain: dict[str, list[dict]],
    underlying: str,
    expiry: str,
    spot_price: float,
    leg_id: str,
) -> None:
    ce_by_strike = {r['strike']: r for r in chain.get('CE', [])}
    pe_by_strike = {r['strike']: r for r in chain.get('PE', [])}
    all_strikes  = sorted(set(ce_by_strike) | set(pe_by_strike))

    cache_key = (str(underlying or '').strip().upper(), str(expiry or '').strip()[:10])
    should_print_stdout = cache_key not in _FIRST_FULL_CHAIN_PRINTED
    sep = '[LIVE CHAIN] ' + '─' * 110

    def _emit(line: str) -> None:
        entry_print(line)
        if should_print_stdout:
            # print(line, flush=True)

            pass
    _emit(
        f'\n[LIVE CHAIN] leg={leg_id}  {underlying}  expiry={expiry}  '
        f'spot={spot_price}  strikes={len(all_strikes)}'
    )
    _emit(sep)
    _emit(
        f'[LIVE CHAIN] {"CE_LTP":>9}  {"CE_IV%":>7}  {"CE_Delta":>9}  │'
        f'  {"STRIKE":>7}  │  {"PE_Delta":>9}  {"PE_IV%":>7}  {"PE_LTP":>9}'
    )
    _emit(sep)
    atm = _atm_from_spot(spot_price, underlying)
    for s in all_strikes:
        ce = ce_by_strike.get(s, {})
        pe = pe_by_strike.get(s, {})
        atm_marker = ' ←ATM' if int(s) == atm else ''
        _emit(
            f'[LIVE CHAIN] {_safe_float(ce.get("ltp")):>9.2f}  '
            f'{_safe_float(ce.get("iv")):>7.2f}  '
            f'{_safe_float(ce.get("delta")):>9.4f}  │'
            f'  {int(s):>7}  │  '
            f'{_safe_float(pe.get("delta")):>9.4f}  '
            f'{_safe_float(pe.get("iv")):>7.2f}  '
            f'{_safe_float(pe.get("ltp")):>9.2f}'
            f'{atm_marker}'
        )
    _emit(sep + '\n')
    if should_print_stdout:
        _FIRST_FULL_CHAIN_PRINTED.add(cache_key)


# ── strike selection from live chain ─────────────────────────────────────────

def entry_needs_greeks(entry_kind: str) -> bool:
    """True only for EntryByDelta / EntryByDeltaRange — every other entry kind
    (Premium*, ATM/OTMn/ITMn, StraddlePrice, SyntheticFuture, AtmMultiplier) only
    ever reads ltp off a chain row, never iv/delta/gamma/theta/vega, so callers
    resolving one of those don't need fetch_full_chain's compute_greeks=True
    Black-Scholes pass at all. Matches the same substring convention already used
    for this check elsewhere (e.g. execution_socket.py's 'DeltaRange' in
    entry_kind, kite_delta_chain.py's _DELTA_ENTRY_TYPES) — no other entry_kind
    string contains "Delta"."""
    return 'Delta' in str(entry_kind or '')


def select_strike_live(
    chain: dict[str, list[dict]],
    entry_kind: str,
    strike_param_raw: Any,
    option_type: str,
    position: str,
    spot_price: float,
    underlying: str,
    leg_id: str = '',
    atm_step_override: int | None = None,
    atm_strike_override: float | None = None,
) -> dict | None:
    """
    Select a strike from the live chain based on entry_kind.
    Returns {'strike', 'ltp', 'token', 'symbol', 'meta'} or None.

    atm_step_override / atm_strike_override: for underlyings _atm_step's
    _STRIKE_STEP_MAP doesn't know (anything outside NIFTY/BANKNIFTY/
    FINNIFTY/MIDCPNIFTY/SENSEX/BANKEX — e.g. Delta Exchange's BTC/ETH,
    whose real strike interval varies by price level, not a fixed NSE-style
    constant), _atm_step's silent `100` default would select a nonexistent
    or wrong strike. Every one of the 8 selection algorithms below is
    otherwise a pure function of the chain rows + step/atm — no other
    NSE-specific assumption — so a caller that already knows its own
    chain's real step/atm (e.g. from the chain-builder's own computed
    atm_strike/strike_interval fields) can pass them straight through here
    instead of this function re-deriving (and, for a non-NSE underlying,
    mis-deriving) them itself. None (the default) preserves the exact
    existing NSE behavior for every current caller.
    """
    opt      = option_type.upper()
    rows     = chain.get(opt, [])
    ce_rows  = chain.get('CE', [])
    pe_rows  = chain.get('PE', [])
    step     = atm_step_override if atm_step_override else _atm_step(underlying)
    atm      = atm_strike_override if atm_strike_override else _atm_from_spot(spot_price, underlying)
    sp       = _parse_sp(strike_param_raw)

    print(f'[DEBUG TRACE] select_strike_live leg={leg_id} entry_kind={entry_kind} opt={opt} '
          f'rows_for_opt={len(rows)} ce_rows={len(ce_rows)} pe_rows={len(pe_rows)} step={step} atm={atm}', flush=True)

    if not rows:
        print(f'[DEBUG TRACE] leg={leg_id} NO ROWS for opt={opt} — returning None', flush=True)
        log.warning('[LIVE SELECT] leg=%s no rows for opt=%s', leg_id, opt)
        return None

    # ── helpers ───────────────────────────────────────────────────────────────
    def _row_for_strike(target_strike: float) -> dict | None:
        if not rows:
            return None
        valid = [r for r in rows if _safe_float(r.get('ltp')) > 0]
        pool  = valid if valid else rows
        return min(pool, key=lambda r: abs(_safe_float(r.get('strike')) - target_strike))

    def _result(row: dict, meta: dict | None = None) -> dict:
        # Fires exactly once per leg — only when a strike is actually being
        # selected for a new entry — never on a pending/failed check, so this
        # can't spam logs or add tick-loop CPU cost while a leg sits waiting.
        print(
            f'[ENTRY OPTION CHAIN] leg={leg_id} underlying={underlying} opt={opt} '
            f'entry_kind={entry_kind} spot={spot_price} atm={atm} strike_parameter={strike_param_raw!r} '
            f'→ selected strike={row.get("strike")} ltp={row.get("ltp")} token={row.get("token")} '
            f'meta={meta or {}}',
            flush=True,
        )
        return {
            'strike': _safe_float(row.get('strike')),
            'ltp':    _safe_float(row.get('ltp')),
            # Only present on a crypto (Delta) chain row (see delta_exchange_client._leg_row)
            # — the unscaled points quote, 0.0 for an NSE row where it doesn't exist. Callers
            # that want the points-not-$ convention read this in preference to 'ltp'.
            'mark_raw': _safe_float(row.get('mark_raw')),
            'token':  str(row.get('token') or ''),
            'symbol': str(row.get('symbol') or ''),
            'iv':     _safe_float(row.get('iv')),
            'delta':  _safe_float(row.get('delta')),
            'meta':   meta or {},
        }

    # ── PremiumCloseToStraddle ────────────────────────────────────────────────
    if 'PremiumCloseToStraddle' in entry_kind:
        multiplier = _safe_float(sp.get('Multiplier') or 0.5)
        atm_ce = _find_atm_row(ce_rows, atm)
        atm_pe = _find_atm_row(pe_rows, atm)
        ce_ltp = _safe_float(atm_ce.get('ltp')) or _mid_price(atm_ce)
        pe_ltp = _safe_float(atm_pe.get('ltp')) or _mid_price(atm_pe)
        straddle = ce_ltp + pe_ltp
        print(f'[DEBUG TRACE] leg={leg_id} PremiumCloseToStraddle atm={atm} multiplier={multiplier} '
              f'atm_ce_strike={atm_ce.get("strike")} atm_ce_ltp={atm_ce.get("ltp")} '
              f'atm_pe_strike={atm_pe.get("strike")} atm_pe_ltp={atm_pe.get("ltp")} '
              f'ce_ltp_used={ce_ltp} pe_ltp_used={pe_ltp} straddle={straddle}', flush=True)
        if straddle <= 0:
            print(f'[DEBUG TRACE] leg={leg_id} BLOCKED straddle<=0 — returning None', flush=True)
            log.warning('[LIVE SELECT] leg=%s straddle=0 — skipping', leg_id)
            return None
        target = straddle * multiplier
        # Only match against rows the chain actually has a live price for — an
        # incomplete/rate-limited fetch (routinely the case for a big chain like
        # SENSEX's, see broker_gateway.get_broker_rest_quotes' REST rate-gate)
        # leaves most rows at ltp=0, and unfiltered min() by |ltp-target| happily
        # "matches" one of those zeros as if it were a real premium — verified
        # against a live SENSEX PremiumCloseToStraddle pick that landed on a
        # 7800-point-away strike with ltp=0 while ce/pe_atm_price were both real.
        priced_rows = [r for r in rows if _safe_float(r.get('ltp')) > 0]
        print(f'[DEBUG TRACE] leg={leg_id} PremiumCloseToStraddle target={target} '
              f'total_rows={len(rows)} priced_rows={len(priced_rows)}', flush=True)
        if not priced_rows:
            print(f'[DEBUG TRACE] leg={leg_id} BLOCKED chain not priced yet (0/{len(rows)} rows have ltp>0) — returning None', flush=True)
            log.warning('[LIVE SELECT] leg=%s method=StraddlePct chain not priced yet (all ltp=0) — skipping', leg_id)
            return None
        row = min(priced_rows, key=lambda r: abs(_safe_float(r.get('ltp')) - target))
        print(f'[DEBUG TRACE] leg={leg_id} PremiumCloseToStraddle picked strike={row.get("strike")} ltp={row.get("ltp")}', flush=True)
        entry_print(
            f'[LIVE SELECT] leg={leg_id} method=StraddlePct '
            f'atm={atm} ce={ce_ltp} pe={pe_ltp} straddle={round(straddle,2)} '
            f'target={round(target,2)} → strike={row.get("strike")} ltp={row.get("ltp")}'
        )
        return _result(row, {
            'atm_strike': atm, 'ce_atm_price': ce_ltp, 'pe_atm_price': pe_ltp,
            'straddle': round(straddle, 2), 'target': round(target, 2), 'multiplier': multiplier,
        })

    # ── StraddlePrice ─────────────────────────────────────────────────────────
    if 'StraddlePrice' in entry_kind:
        multiplier = _safe_float(sp.get('Multiplier') or 0.5)
        adjustment = str(sp.get('Adjustment') or 'AdjustmentType.Plus')
        is_plus    = 'Minus' not in adjustment
        atm_ce = _find_atm_row(ce_rows, atm)
        atm_pe = _find_atm_row(pe_rows, atm)
        straddle = _safe_float(atm_ce.get('ltp')) + _safe_float(atm_pe.get('ltp'))
        offset     = multiplier * straddle
        raw_strike = atm + offset if is_plus else atm - offset
        final_str  = int(round(raw_strike / step) * step)
        row = _row_for_strike(final_str)
        if not row:
            return None
        entry_print(
            f'[LIVE SELECT] leg={leg_id} method=StraddlePrice '
            f'straddle={round(straddle,2)} offset={round(offset,2)} '
            f'{"+" if is_plus else "-"} → strike={final_str}'
        )
        return _result(row, {
            'atm_strike':    atm,
            'ce_atm_price':  round(_safe_float(atm_ce.get('ltp')), 2),
            'pe_atm_price':  round(_safe_float(atm_pe.get('ltp')), 2),
            'straddle':      round(straddle, 2),
            'multiplier':    multiplier,
            'offset':        round(offset, 2),
            'adjustment':    '+' if is_plus else '-',
        })

    # ── SyntheticFuture ───────────────────────────────────────────────────────
    if 'SyntheticFuture' in entry_kind:
        import re as _re
        atm_ce = _find_atm_row(ce_rows, atm)
        atm_pe = _find_atm_row(pe_rows, atm)
        ce_ltp = _safe_float(atm_ce.get('ltp'))
        pe_ltp = _safe_float(atm_pe.get('ltp'))
        syn_future = atm - pe_ltp + ce_ltp
        syn_atm    = int(round(syn_future / step) * step)
        _sp_str  = str(strike_param_raw or '')
        m  = _re.search(r'OTM(\d+)', _sp_str)
        m2 = _re.search(r'ITM(\d+)', _sp_str)
        _raw_offset = int(m.group(1)) if m else (-int(m2.group(1)) if m2 else 0)
        # PE: OTM is below syn_atm, ITM is above syn_atm
        offset_n  = -_raw_offset if opt == 'PE' else _raw_offset
        final_str = syn_atm + offset_n * step
        row = _row_for_strike(final_str)
        if not row:
            return None
        _syn_label = f'OTM{abs(_raw_offset)}' if _raw_offset > 0 else (f'ITM{abs(_raw_offset)}' if _raw_offset < 0 else 'ATM')
        entry_print(
            f'[LIVE SELECT] leg={leg_id} method=SyntheticFuture+{_syn_label} '
            f'ce={ce_ltp} pe={pe_ltp} syn={round(syn_future,2)} '
            f'syn_atm={syn_atm} offset={offset_n} → strike={final_str}'
        )
        return _result(row, {
            'atm_strike': atm, 'ce_atm_price': ce_ltp, 'pe_atm_price': pe_ltp,
            'synthetic_future': round(syn_future, 2),
        })

    # ── AtmMultiplier ─────────────────────────────────────────────────────────
    if 'AtmMultiplier' in entry_kind:
        multiplier  = _safe_float(strike_param_raw) if not isinstance(strike_param_raw, dict) else 1.0
        raw_strike  = atm * multiplier
        final_str   = int(round(raw_strike / step) * step)
        row = _row_for_strike(final_str)
        if not row:
            entry_print(f'[LIVE SELECT] leg={leg_id} method=AtmMultiplier no chain row for strike={final_str} — skipped')
            return None
        actual_strike = _safe_float(row.get('strike'))
        if abs(actual_strike - final_str) > step:
            entry_print(
                f'[LIVE SELECT] leg={leg_id} method=AtmMultiplier '
                f'target={final_str} nearest={actual_strike} gap={abs(actual_strike - final_str)} > step={step} — skipped'
            )
            return None
        pct = round((multiplier - 1) * 100, 4)
        entry_print(f'[LIVE SELECT] leg={leg_id} method=AtmMultiplier atm={atm} mult={multiplier} pct={pct:+.4g}% → strike={final_str}')
        return _result(row, {'atm_strike': atm, 'multiplier': multiplier})

    # A crypto (Delta) row's mark_raw is the points value a user actually reads off
    # the chain and types into StrikeParameter (e.g. "15") — Delta's own quoted
    # premium. row['ltp'] is that same premium scaled down by contract_value
    # (0.001 BTC / 0.01 ETH), always well under $1, so matching a typed target like
    # 15/45/65 against 'ltp' can never land near the intended strike — effectively
    # picks whatever's mathematically closest to zero. mark_raw is 0.0 (falsy) on
    # an NSE row, where 'ltp' already IS the real per-contract price — falls back
    # to it there, so NSE matching is unchanged.
    def _match_price(r: dict) -> float:
        return _safe_float(r.get('mark_raw')) or _safe_float(r.get('ltp'))

    # ── PremiumRange ──────────────────────────────────────────────────────────
    if 'PremiumRange' in entry_kind:
        lower = _safe_float(sp.get('LowerRange') or 0)
        upper = _safe_float(sp.get('UpperRange') or 0)
        mid   = (lower + upper) / 2
        # _match_price(r) > 0 excludes not-yet-priced rows (chain fetch still
        # incomplete) — see PremiumCloseToStraddle's identical guard above.
        valid = [r for r in rows if _match_price(r) > 0 and lower <= _match_price(r) <= upper]
        if not valid:
            entry_print(f'[LIVE SELECT] leg={leg_id} method=PremiumRange no strikes in [{lower},{upper}] — skipped')
            return None
        row = min(valid, key=lambda r: abs(_match_price(r) - mid))
        entry_print(f'[LIVE SELECT] leg={leg_id} method=PremiumRange [{lower},{upper}] mid={mid} → strike={row.get("strike")} ltp={_match_price(row)}')
        return _result(row, {'lower_range': lower, 'upper_range': upper})

    # ── PremiumGEQ / PremiumLTE / Premium ─────────────────────────────────────
    if 'Premium' in entry_kind:
        target_val = _safe_float(strike_param_raw) if not isinstance(strike_param_raw, dict) else 0.0
        ek_lower   = entry_kind.lower()
        is_geq     = 'geq' in ek_lower
        is_lte     = 'lte' in ek_lower or 'leq' in ek_lower
        is_closest = not is_geq and not is_lte  # plain EntryByPremium → Closest Premium

        if is_closest:
            # pick the strike whose price is absolutely nearest to target (above OR below)
            # _match_price(r) > 0 excludes not-yet-priced rows — see
            # PremiumCloseToStraddle's identical guard above.
            below = sorted(
                [r for r in rows if 0 < _match_price(r) <= target_val],
                key=lambda r: _match_price(r), reverse=True
            )
            above = sorted(
                [r for r in rows if _match_price(r) >= target_val and _match_price(r) > 0],
                key=lambda r: _match_price(r)
            )
            b = below[0] if below else None
            a = above[0] if above else None
            if not b and not a:
                entry_print(f'[LIVE SELECT] leg={leg_id} method=ClosestPremium target={target_val} — no strikes found, skipped')
                return None
            if not b:
                row = a
            elif not a:
                row = b
            else:
                diff_b = abs(_match_price(b) - target_val)
                diff_a = abs(_match_price(a) - target_val)
                row = b if diff_b <= diff_a else a  # on tie pick below (conservative)
            entry_print(f'[LIVE SELECT] leg={leg_id} method=ClosestPremium target={target_val} → strike={row.get("strike")} price={_match_price(row)} diff={round(abs(_match_price(row) - target_val), 2)}')
        elif is_geq:
            candidates = sorted(
                [r for r in rows if _match_price(r) >= target_val and _match_price(r) > 0],
                key=lambda r: _match_price(r)
            )
            if not candidates:
                entry_print(f'[LIVE SELECT] leg={leg_id} method=Premium no strike ≥ {target_val} — skipped')
                return None
            row = candidates[0]
            entry_print(f'[LIVE SELECT] leg={leg_id} method=Premium ≥{target_val} → strike={row.get("strike")} price={_match_price(row)}')
        else:
            candidates = sorted(
                [r for r in rows if 0 < _match_price(r) <= target_val],
                key=lambda r: _match_price(r), reverse=True
            )
            if not candidates:
                entry_print(f'[LIVE SELECT] leg={leg_id} method=Premium no strike ≤ {target_val} — skipped')
                return None
            row = candidates[0]
            entry_print(f'[LIVE SELECT] leg={leg_id} method=Premium ≤{target_val} → strike={row.get("strike")} price={_match_price(row)}')
        return _result(row)

    # ── DeltaRange ────────────────────────────────────────────────────────────
    if 'DeltaRange' in entry_kind:
        from features.delta_selector import select_delta_range, print_delta_chain_table  # type: ignore
        lower_pct = _safe_float(sp.get('LowerRange') or 0)
        upper_pct = _safe_float(sp.get('UpperRange') or 0)
        print_delta_chain_table(rows, underlying, '', opt, 'EntryByDeltaRange', leg_id, spot_price)
        chosen = select_delta_range(rows, lower_pct, upper_pct, opt, position, leg_id, spot_price)
        if not chosen:
            return None
        return _result(chosen, {'lower_pct': lower_pct, 'upper_pct': upper_pct,
                                 'selected_delta': _safe_float(chosen.get('delta'))})

    # ── Delta (closest) ───────────────────────────────────────────────────────
    if 'Delta' in entry_kind:
        from features.delta_selector import select_closest_delta, print_delta_chain_table  # type: ignore
        target_pct = _safe_float(strike_param_raw) if not isinstance(strike_param_raw, dict) else 50.0
        print_delta_chain_table(rows, underlying, '', opt, 'EntryByDelta', leg_id, spot_price)
        chosen = select_closest_delta(rows, target_pct, opt, leg_id)
        if not chosen:
            return None
        return _result(chosen, {'target_delta_pct': target_pct,
                                 'selected_delta': _safe_float(chosen.get('delta'))})

    # ── ATM / ATM offset (StrikeType.OTMn / ITMn) ────────────────────────────
    import re as _re
    sp_str   = str(strike_param_raw or '')
    m_otm    = _re.search(r'OTM(\d+)', sp_str)
    m_itm    = _re.search(r'ITM(\d+)', sp_str)
    _raw_offset = int(m_otm.group(1)) if m_otm else (-int(m_itm.group(1)) if m_itm else 0)
    # PE direction is reversed: OTM is below ATM, ITM is above ATM
    offset_n  = -_raw_offset if opt == 'PE' else _raw_offset
    final_str = atm + offset_n * step
    label = f'OTM{abs(_raw_offset)}' if _raw_offset > 0 else (f'ITM{abs(_raw_offset)}' if _raw_offset < 0 else 'ATM')

    # print available strikes near target so mismatch is easy to diagnose
    near = sorted(
        [_safe_float(r.get('strike')) for r in rows
         if abs(_safe_float(r.get('strike')) - final_str) <= step * 2],
    )
    entry_print(f'[LIVE SELECT] leg={leg_id} method={label} spot={spot_price} atm={atm} target={final_str} strikes_near_target={near}')
    print(f'[DEBUG TRACE] leg={leg_id} StrikeType method={label} target_strike={final_str} '
          f'strikes_near_target={near}', flush=True)

    row = _row_for_strike(final_str)
    if not row:
        print(f'[DEBUG TRACE] leg={leg_id} BLOCKED no row found for target_strike={final_str} — returning None', flush=True)
        return None
    actual_strike = _safe_float(row.get('strike'))
    if actual_strike != final_str:
        entry_print(
            f'[LIVE SELECT] leg={leg_id} method={label} WARNING: '
            f'target={final_str} NOT in chain → nearest={actual_strike} selected instead'
        )
    print(f'[DEBUG TRACE] leg={leg_id} StrikeType picked strike={actual_strike} ltp={row.get("ltp")}', flush=True)
    entry_print(f'[LIVE SELECT] leg={leg_id} method={label} → strike={actual_strike} ltp={_safe_float(row.get("ltp"))}')
    return _result(row, {'atm_strike': atm, 'offset': offset_n})
