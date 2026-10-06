"""
broker_gateway.py
─────────────────
Single broker abstraction layer — THE ONE FILE that changes when switching brokers.

Architecture:
  • All market-data and trading operations across the system import from here.
  • Never import kite_* / dhan_* directly from business-logic files.
  • Active broker is read from kite_market_config (enabled=true, broker=kite|dhan).
  • To add a new broker: create <broker>_ticker.py + <broker>_broker_ws.py +
    <broker>_broker.py with the same public function signatures, then wire them
    in the routing sections below.

Current supported brokers: kite (Zerodha), dhan (DhanHQ)
"""

from __future__ import annotations

import os
import threading
import time

# ── Active broker detection ───────────────────────────────────────────────────
# Every process (algo.trade, algo.simulator, algo.scanner, algo.websocket) has
# its own copy of this module-level cache. It used to be cached forever after
# the first read ("restart to switch"), which meant flipping the enabled
# broker in kite_market_config only ever took effect in whichever single
# process happened to call reset_broker_cache() (algo.trade's broker-login
# endpoints) — every other process kept dialing the old broker (e.g. Kite,
# with a dead/expired token → repeated 403s) until it was manually restarted.
# A short TTL instead means every process re-checks Mongo on its own within
# a bounded window, so a broker switch reaches all of them without needing a
# coordinated restart.
_broker_cache: list[str] = []
_broker_cache_at = 0.0
_broker_cache_ttl = 20.0  # seconds
_broker_lock  = threading.Lock()


def _active_broker() -> str:
    """Returns 'kite' or 'dhan' based on kite_market_config enabled record."""
    global _broker_cache_at
    now = time.monotonic()
    if _broker_cache and (now - _broker_cache_at) < _broker_cache_ttl:
        return _broker_cache[0]
    with _broker_lock:
        now = time.monotonic()
        if _broker_cache and (now - _broker_cache_at) < _broker_cache_ttl:
            return _broker_cache[0]
        try:
            from features.mongo_data import MongoData  # type: ignore
            _db = MongoData()
            try:
                cfg = _db._db['kite_market_config'].find_one({'enabled': True}) or {}
                name = str(cfg.get('broker') or 'kite').strip().lower()
                # print(f'[ACTIVE BROKER] resolved={name!r} from kite_market_config enabled doc (pid={os.getpid()})')
            finally:
                _db.close()
        except Exception:
            # Transient DB hiccup — keep serving the last known-good value
            # instead of collapsing to 'kite' and flipping brokers on a blip.
            name = _broker_cache[0] if _broker_cache else 'kite'
        _broker_cache[:] = [name]
        _broker_cache_at = now
        return name


def get_active_broker_token_status() -> tuple[bool, str]:
    """
    (is_valid, message) for the kite_market_config record currently marked
    enabled=True. Checks token presence and, where the broker stores one
    (Dhan's expiry_time — tokens expire ~24h after login), whether it has
    already expired. Kite has no stored expiry — its session is verified
    live by the TokenException handling at each kite.quote() call site
    instead, so this is presence-only for kite.

    Without this, a missing/expired token just makes every downstream quote
    call fail silently and the option chain renders as ltp=0 for every
    strike — indistinguishable from "broker has no data right now".
    """
    from features.mongo_data import MongoData  # type: ignore
    from datetime import datetime as _dt

    broker = _active_broker()
    _db = MongoData()
    try:
        cfg = _db._db['kite_market_config'].find_one({'broker': broker, 'enabled': True}) or {}
    finally:
        _db.close()

    if not cfg:
        return False, f"No {broker.capitalize()} broker is enabled in kite_market_config — please login from Broker Login."

    access_token = str(cfg.get('access_token') or '').strip()
    if not access_token:
        return False, f"{broker.capitalize()} is not logged in — please login from Broker Login."

    expiry_time = str(cfg.get('expiry_time') or '').strip()
    if expiry_time:
        try:
            if _dt.fromisoformat(expiry_time) <= _dt.now():
                return False, f"{broker.capitalize()} session expired — please re-login from Broker Login."
        except ValueError:
            pass

    return True, ""


def reset_broker_cache() -> None:
    """Call if broker config changes at runtime (e.g. switching between kite↔dhan)."""
    with _broker_lock:
        _broker_cache.clear()


# ── Ticker manager proxy ──────────────────────────────────────────────────────
# Delegates attribute/method access to the correct broker ticker at runtime.

class _BrokerTickerProxy:
    """
    Proxy that routes to kite_ticker or dhan_ticker based on active broker.

    In central-tick mode (set_central_client called at service startup),
    all routing goes to the CentralTickClient instead — one broker WS
    connection lives in algo.websocket and all other services share it.
    Call set_central_client(None) to revert to direct broker mode.
    """

    _central: object = None  # CentralTickClient instance when in central mode

    @property
    def _delegate(self):
        if self._central is not None:
            return self._central
        if _active_broker() == 'dhan':
            from features.dhan_ticker import dhan_ticker_manager  # type: ignore
            return dhan_ticker_manager
        from features.kite_ticker import ticker_manager  # type: ignore
        return ticker_manager

    def set_central_client(self, client) -> None:
        """
        Switch this proxy to use a CentralTickClient instead of a direct
        broker connection. Call from algo.trade / algo.simulator startup
        AFTER removing _auto_start_ticker from on_startup so the service
        does not also open its own broker WS.
        Pass None to revert to direct broker mode.
        """
        type(self)._central = client

    @property
    def ltp_map(self):           return self._delegate.ltp_map

    @property
    def spot_map(self):          return self._delegate.spot_map

    @property
    def status(self):            return self._delegate.status

    @property
    def tick_count(self):        return self._delegate.tick_count

    @property
    def started_at(self):        return self._delegate.started_at

    @property
    def error_msg(self):         return self._delegate.error_msg

    @property
    def subscribed_tokens(self): return self._delegate.subscribed_tokens

    @property
    def chain_subscribed_tokens(self): return self._delegate.chain_subscribed_tokens

    @property
    def oi_map(self):
        # Kite's ticker doesn't track OI the same way Dhan's does — empty
        # dict there, real data on Dhan (direct or via CentralTickClient).
        return getattr(self._delegate, 'oi_map', {})

    @property
    def bid_map(self):
        # Best (level-0) bid, F&O legs only (RESP_FULL packets) — see dhan_ticker.py's
        # depth parsing and CentralTickClient's changed_bid_map relay. Empty on Kite
        # (no equivalent tracked) or for any token never subscribed in Full mode.
        return getattr(self._delegate, 'bid_map', {})

    @property
    def ask_map(self):
        return getattr(self._delegate, 'ask_map', {})

    @property
    def bid_qty_map(self):
        # Size behind bid_map's price — see dhan_ticker.py's depth parsing and
        # CentralTickClient's changed_bid_qty_map relay. Empty on Kite (no
        # equivalent tracked) or the direct dhan_ticker_manager path before it's
        # ticked; callers (e.g. DhanAdapter.quote()'s MPP depth walk) must treat
        # missing/zero here as "coverage unknown," never as "zero size resting."
        return getattr(self._delegate, 'bid_qty_map', {})

    @property
    def ask_qty_map(self):
        return getattr(self._delegate, 'ask_qty_map', {})

    @property
    def ltp_ts_map(self):
        return getattr(self._delegate, 'ltp_ts_map', {})

    @property
    def prev_close_map(self):
        # Previous trading day's close, from Dhan's dedicated RESP_PREV_CLOSE
        # (packet code 6) WS packets — see dhan_ticker.py. Empty on Kite (no
        # equivalent tracked); callers should keep their Mongo-based fallback
        # for the Kite path / until this map has warmed up post-connect.
        return getattr(self._delegate, 'prev_close_map', {})

    @property
    def _ticker(self):           return self._delegate._ticker

    def get_ltp(self, token):            return self._delegate.get_ltp(token)
    def get_spot(self, underlying):      return self._delegate.get_spot(underlying)
    def get_status(self):                return self._delegate.get_status()
    def add_tick_listener(self, l):      return self._delegate.add_tick_listener(l)
    def remove_tick_listener(self, l):   return self._delegate.remove_tick_listener(l)
    def register_option_token(self, token, label=""):
        return self._delegate.register_option_token(token, label)
    def subscribe_tokens(self, ids, exchange='NSE_FNO'):
        return self._delegate.subscribe_tokens(ids, exchange)
    def warm_chain_tokens(self, ids, exchange='NSE_FNO'):
        # Dhan-only (chain-feed connection pool, see dhan_ticker.py). No-op
        # for Kite — fetch_full_chain's Kite path always REST-fetches the
        # whole chain in one batched call anyway, no per-token warm needed.
        fn = getattr(self._delegate, 'warm_chain_tokens', None)
        if fn is not None:
            return fn(ids, exchange)
    def start(self, db):                 return self._delegate.start(db)
    def stop(self):                      return self._delegate.stop()
    def restart(self, db):               return self._delegate.restart(db)


broker_ticker_manager = _BrokerTickerProxy()


# ── Credential / WebSocket functions — broker-routed ─────────────────────────
# All functions have the same signature as kite_broker_ws equivalents.

def get_broker_ltp_map() -> dict[str, float]:
    if broker_ticker_manager._central is not None:
        # Central-tick mode (algo.trade / algo.simulator): the per-process
        # dhan_ticker_manager/kite ticker_manager singletons below are never
        # started here — only algo.websocket owns the real broker WS. Reading
        # them directly always returns {} in this mode; route through the
        # proxy to the shared CentralTickClient instead.
        return dict(broker_ticker_manager.ltp_map or {})
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import get_ltp_map  # type: ignore
        return get_ltp_map()
    from features.kite_broker_ws import get_ltp_map  # type: ignore
    return get_ltp_map()


_REST_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}  # token → (epoch, result)
_REST_QUOTE_CACHE_TTL = 3.0  # seconds — avoid 429 rate limit

# token → last-seen-good {"ltp", "oi"}. Dhan's REST quote endpoint is rate
# limited to ~1 req/sec per account; any concurrent caller (other open tabs/
# pages polling the same broker) can push a burst over that limit and Dhan
# returns 429. Previously that silently fell through to ltp=0 ("unavailable"),
# which the UI showed as a literal 0.00 LTP. Never evict this — a stale-but-
# real price is always a better fallback than 0.
_LAST_GOOD_QUOTE: dict[str, dict] = {}

# Serializes the ACTUAL Dhan /marketfeed/quote send (the network round trip,
# not the cheap WS/cache pre-checks before it) so at most one thread is ever
# inside a Dhan REST dispatch **for a given Dhan account** at a time.
# wait_for_dhan_slot's Mongo-backed clock already spaces calls ~1.05s apart
# per account, but two threads that both decide "I need to fetch" within the
# same tick (confirmed live: async_entry_engine.py and execution_socket.py
# both evaluating the same fast-forward leg, each independently calling
# fetch_full_chain -> here) each waited for a slot and then BOTH sent —
# Dhan's per-account rate limit is real-time on their side, not just "one
# call per this process's clock", so two callers each honestly waiting for
# *their own* slot can still land two sends close enough together to both
# 429. Taking this lock before dispatch, and re-checking `missing` against
# _LAST_GOOD_QUOTE/_REST_QUOTE_CACHE right after acquiring it (see
# get_broker_rest_quotes), turns that race into: the second caller either
# reuses what the first one just fetched for free, or — for a genuinely
# disjoint token set — still only ever sends after the first one's dispatch
# has fully returned, never overlapping it.
#
# Keyed per Dhan account (client_id via _dhan_gate_id), NOT a single global
# lock — this platform serves many users, each with their own Dhan account;
# a single global lock would serialize User A's dispatch behind User B's
# even though they share no real rate limit (same reasoning as
# _dhan_gate_id's own per-account design below). A prior version of this
# lock was global and is the one thing in this comment history that was
# actually wrong for a multi-user deployment — fixed here.
_DHAN_QUOTE_SEND_LOCKS: dict[str, threading.Lock] = {}
_DHAN_QUOTE_SEND_LOCKS_META = threading.Lock()


def _get_dhan_send_lock(client_id: str = "") -> threading.Lock:
    gid = _dhan_gate_id(client_id)
    with _DHAN_QUOTE_SEND_LOCKS_META:
        lock = _DHAN_QUOTE_SEND_LOCKS.get(gid)
        if lock is None:
            lock = threading.Lock()
            _DHAN_QUOTE_SEND_LOCKS[gid] = lock
        return lock


# Full parsed Dhan /marketfeed/quote payload per token — ltp/oi/volume/prev_close
# AND the full multi-level depth (with quantity), all from ONE response, since
# Dhan returns all of it together already (see _dispatch_dhan_quotes_full).
# Shared by every caller that needs ANY of that data (chain-building LTP callers
# via get_broker_rest_quotes, MPP bid/ask-with-quantity callers via
# DhanAdapter.quote() in dhan_broker.py) so a token fetched for one purpose is
# immediately free for the other — previously these were two separate REST
# dispatch paths with no shared cache at all.
_FULL_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}  # token -> (epoch, full_quote)
_FULL_QUOTE_CACHE_TTL = _REST_QUOTE_CACHE_TTL  # same freshness window as the ltp/oi-only cache

# Per-account in-flight registry: a token already being fetched by another
# thread attaches to that fetch's Event instead of triggering its own — the
# leader/follower pattern _get_dhan_spot_coalesced (execution_socket.py) uses
# for spot quotes, applied here to option-chain/MPP quote tokens.
_FULL_QUOTE_INFLIGHT: dict[str, dict[str, threading.Event]] = {}  # client_id -> {token: Event}
_FULL_QUOTE_INFLIGHT_META = threading.Lock()

# ── Global Dhan /marketfeed/quote rate gate ───────────────────────────────────
# This app has *several* independent callers of Dhan's quote endpoint —
# get_broker_rest_quotes() below, api.py's _fetch_dhan_market_data() (option
# chain + stock spot), execution_socket.py's _fetch_dhan_index_quotes()
# (index spot/change%), and live_quote_socket.py's background 3s REST-refresh
# loop. Each one used to call Dhan directly with no idea any of the others
# existed, so any two firing within Dhan's ~1 req/sec-per-account window
# would 429 each other — confirmed live: an isolated test script calling the
# exact same endpoint with the exact same tokens got real data every time,
# while the same call made *through* the running server (competing with the
# live-quote WS's background refresh loop) got 429'd consistently. Every
# caller now funnels through dhan_quote_post() so the whole app shares one
# clock instead of each call site guessing with its own ad-hoc sleep.
#
# That fix held while everything ran as one process. It's since been split
# into 5 separate services (algo.trade/simulator/scanner/websocket/order),
# each its own OS process importing this same file — a threading.Lock/module
# global only serializes calls *within* one process, so each service quietly
# went back to pacing itself to ~1 req/sec independently. Five processes each
# doing that still blow past Dhan's real per-account limit combined, so the
# exact 429 storm this comment describes came back (confirmed live 2026-07-16:
# a place-order call 429'd with "Too many requests" while other services were
# also polling quotes). The clock itself now lives in Mongo — the one thing
# every service already shares — instead of a process-local variable, so the
# pacing is global across all 5 processes again, not just within each one.
_DHAN_QUOTE_MIN_INTERVAL = 1.05  # seconds
_DHAN_QUOTE_GATE_COLLECTION = "dhan_quote_rate_gate"
_DHAN_QUOTE_GATE_ID = "clock"

# Small head-start for Live-mode callers racing Fast-Forward/Forward-Test for the
# same freshly-available Dhan rate-gate slot (see wait_for_dhan_slot's handicap_ms).
# 80ms ≈ several of _claim_dhan_slot's own 20ms retry ticks — comfortably enough for
# Live to win the race almost always, small enough that FF/FT's rare cold-token REST
# fallback (option_leg_prewarm.py keeps this rare) barely notices.
NON_LIVE_DHAN_SLOT_HANDICAP_MS = 80.0


def dhan_slot_handicap_ms(activation_mode: str) -> float:
    return 0.0 if str(activation_mode or '').strip() == 'live' else NON_LIVE_DHAN_SLOT_HANDICAP_MS


def _dhan_gate_id(client_id: str = "") -> str:
    """
    Per-account gate key. Dhan's quote rate limit is per-account (per
    client_id), not a platform-wide budget — two different users' Dhan
    accounts don't compete for the same 1 req/sec allowance. Originally
    this gate was a single shared "clock" doc (see the 2026-07-16 429-storm
    history below _DHAN_QUOTE_MIN_INTERVAL's definition) because at the
    time every caller shared one account; as this platform scales to many
    users each with their own Dhan account, serializing all of them onto
    one clock is unnecessarily conservative — 1000 different accounts'
    quote calls would needlessly queue behind each other for no reason
    Dhan's own API would ever enforce.

    Falls back to the original "clock" id when client_id is unknown/empty
    (a caller that hasn't been updated to pass it yet, or a genuinely
    shared/platform-level call) — same behavior as before this change,
    not a regression for any caller that doesn't pass client_id.
    """
    cid = str(client_id or "").strip()
    return f"clock:{cid}" if cid else _DHAN_QUOTE_GATE_ID


def _claim_dhan_slot(min_interval: float, client_id: str = "") -> tuple[bool, float]:
    """
    Attempt to atomically claim the next Dhan quote slot against this
    account's Mongo-backed clock (see _dhan_gate_id). Returns (claimed,
    last_call_at) — last_call_at is this call's own claim time if claimed,
    otherwise whichever process currently holds the most recent slot (so
    the caller can compute an exact retry wait instead of busy-polling on
    a fixed interval).
    """
    from features.mongo_data import MongoData  # type: ignore

    gate_id = _dhan_gate_id(client_id)
    now = time.time()
    coll = MongoData()._db[_DHAN_QUOTE_GATE_COLLECTION]
    updated = coll.find_one_and_update(
        {"_id": gate_id, "last_call_at": {"$lte": now - min_interval}},
        {"$set": {"last_call_at": now}},
    )
    if updated is not None:
        return True, now
    try:
        coll.insert_one({"_id": gate_id, "last_call_at": now})
        return True, now
    except Exception:
        pass  # doc already exists (this call or another process lost the race) — fall through
    existing = coll.find_one({"_id": gate_id}, {"last_call_at": 1})
    return False, float((existing or {}).get("last_call_at") or now)


def wait_for_dhan_slot(min_interval: float = _DHAN_QUOTE_MIN_INTERVAL, client_id: str = "", handicap_ms: float = 0.0) -> None:
    """
    Block until this account's Dhan rate-gate clock (Mongo-backed,
    cross-process, per client_id — see _claim_dhan_slot) has a free slot,
    then claim it.

    Same clock as dhan_quote_post() above, but blocking instead of
    skip-on-miss — for callers that need the call to eventually succeed
    (e.g. historical-data backfills) rather than callers that are fine
    falling back to a cached value (live quote polling). Use this so
    non-quote Dhan REST calls line up on the *same per-account* clock as
    the quote pollers instead of running their own independent sleep() and
    429-ing each other, which is the exact failure mode this gate was
    built for.

    handicap_ms: a Fast-Forward/Forward-Test caller (see dhan_slot_handicap_ms)
    sleeps this long BEFORE its first claim attempt, giving a same-moment Live
    request first crack at a freshly-available slot. 0 (Live, and every other
    caller) is a no-op — behavior identical to before this parameter existed.
    """
    if handicap_ms > 0:
        time.sleep(handicap_ms / 1000.0)
    while True:
        claimed, last_call_at = _claim_dhan_slot(min_interval, client_id)
        if claimed:
            return
        remaining = min_interval - (time.time() - last_call_at)
        time.sleep(max(remaining, 0.02))


def _dhan_quote_http(req_body: dict, access_token: str, client_id: str, timeout: float):
    import requests as _req
    return _req.post(
        "https://api.dhan.co/v2/marketfeed/quote",
        headers={
            "access-token": access_token,
            "client-id": client_id,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        json=req_body,
        timeout=timeout,
    )


def dhan_quote_post(req_body: dict, access_token: str, client_id: str, timeout: float = 15.0):
    """
    POST to Dhan's /v2/marketfeed/quote, throttled per Dhan account
    (client_id) across every caller in every service (see _claim_dhan_slot —
    the clock is Mongo-backed, not process-local, and keyed per account —
    see _dhan_gate_id). Returns None (never raises, never blocks) if called
    too soon after the last call for THIS account anywhere in the app —
    callers already fall back to their own last-good cache for that case,
    which costs nothing and is strictly better than burning that account's
    rate-limit budget on a call likely to 429 anyway.
    """
    claimed, _ = _claim_dhan_slot(_DHAN_QUOTE_MIN_INTERVAL, client_id)
    if not claimed:
        return None
    return _dhan_quote_http(req_body, access_token, client_id, timeout)


def dhan_quote_post_blocking(req_body: dict, access_token: str, client_id: str, timeout: float = 15.0, handicap_ms: float = 0.0):
    """
    Same call as dhan_quote_post(), but waits for this account's rate-gate
    slot instead of skipping when busy — for callers where a skip means
    "this request just lost its data", not "fall back to a cache". A
    request that fetches the index spot then immediately fetches the whole
    option chain (see api.py's get_live_greeks_chain) makes two
    dhan_quote_post() calls within the same handler, microseconds apart —
    far under the 1.05s gate — so the second one always lost the race and
    the entire chain rendered as ltp=0 on every single load, not just under
    real rate-limit contention.

    handicap_ms: see wait_for_dhan_slot / dhan_slot_handicap_ms.
    """
    wait_for_dhan_slot(client_id=client_id, handicap_ms=handicap_ms)
    return _dhan_quote_http(req_body, access_token, client_id, timeout)


def get_broker_rest_quotes(
    token_ids: list[str],
    db,
    ws_segments: dict[str, str] | None = None,
    handicap_ms: float = 0.0,
    blocking: bool = True,
) -> dict[str, dict]:
    """
    Return {token_str: {"ltp": float, "oi": int}} using:
      - Dhan WS ltp_map / oi_map where available
      - Dhan REST /marketfeed/quote fallback for missing tokens

    blocking: True (default) is unchanged behavior for every existing caller
    (trade entry, chain building) — a caller that needs to guarantee it has
    real data before acting waits for the REST dispatch (rate-gate wait +
    up to 4 retries on a 429). False is for read-only display callers (e.g.
    the positions-list API) that must answer fast even with slightly-stale
    LTP: it never sends a synchronous REST call from this invocation — it
    returns immediately with whatever WS ticks / _LAST_GOOD_QUOTE / the
    short REST cache already have, and fires the actual REST dispatch on a
    background thread purely to warm those shared caches for the *next*
    call. Without this, a positions page with several open positions on
    tokens Dhan hasn't rate-gate-freed yet was paying the full blocking-
    retry cost (up to ~4s) synchronously on every single poll.
      - Handles both NSE_FNO and BSE_FNO (SENSEX/BANKEX)
    Kite: returns {} (caller uses kite_quote_map for LTP+OI).
    """
    if _active_broker() != 'dhan':
        return {}
    # Read through broker_ticker_manager (the proxy defined in this file),
    # NOT a direct dhan_ticker_manager import — in central-tick mode
    # (algo.trade/algo.simulator), the real ticks live in CentralTickClient,
    # not in this process's own (never-started, empty) dhan_ticker_manager.
    # Importing dhan_ticker_manager directly here made every WS lookup miss
    # in those processes, forcing a REST call on every single poll.
    _dtm = broker_ticker_manager

    result: dict[str, dict] = {}

    def _fill_last_good(res: dict[str, dict]) -> dict[str, dict]:
        # Last resort for any token this call couldn't price (most often a
        # 429 burst, see _LAST_GOOD_QUOTE doc above): reuse the last real
        # price we ever saw for it instead of surfacing ltp=0 ("unavailable").
        for t in token_ids:
            if t not in res or not res[t].get("ltp"):
                cached = _LAST_GOOD_QUOTE.get(t)
                if cached:
                    res[t] = cached
        return res

    ws_ltp = _dtm.ltp_map
    ws_oi  = _dtm.oi_map
    ws_ts  = _dtm.ltp_ts_map

    import time as _time
    from datetime import datetime as _dt
    _now_epoch = _time.time()

    # Determine new (un-subscribed) tokens before the loop so prints can be gated.
    # Union of the main connection's subscribed_tokens AND the chain-feed pool's
    # chain_subscribed_tokens — option chain tokens live exclusively in the
    # latter (see dhan_ticker.py's warm_chain_tokens), so checking only
    # subscribed_tokens made every chain token look "never seen" even while it
    # was actively ticking via the chain pool, forcing the expensive blocking
    # dhan_quote_post_blocking()/wait_for_dhan_slot() path (~1s rate-gate wait)
    # below instead of the fast skip-on-busy path a genuinely-warm token should get.
    _subscribed = set(_dtm.subscribed_tokens or []) | set(_dtm.chain_subscribed_tokens or [])
    _not_subscribed = [t for t in token_ids if t not in _subscribed]

    # Populate from WS first — skip stale ticks older than 5 minutes
    for t in token_ids:
        raw_ltp = float(ws_ltp.get(t) or 0)
        oi      = int(ws_oi.get(t) or 0)
        ltp     = raw_ltp
        ts_str  = ws_ts.get(t)
        tick_age_sec = None
        if raw_ltp > 0:
            if ts_str:
                try:
                    tick_age_sec = _now_epoch - _dt.fromisoformat(ts_str).timestamp()
                    if tick_age_sec > 300:
                        ltp = 0.0  # stale — refresh via REST
                except Exception:
                    ltp = 0.0  # can't verify freshness → treat as stale
            else:
                ltp = 0.0  # no timestamp → initial subscription price, treat as stale
        if ltp > 0 or oi > 0:
            result[t] = {"ltp": ltp, "oi": oi}
            if ltp > 0:
                _LAST_GOOD_QUOTE[t] = {"ltp": ltp, "oi": oi}

    # REST fallback for tokens missing LTP (BSE_FNO never gets WS ticks after hours)
    missing = [t for t in token_ids if t not in result or result[t]["ltp"] == 0]
    print(f'[DEBUG TRACE] get_broker_rest_quotes tokens={len(token_ids)} ws_populated={len(result)} '
          f'missing_after_ws={len(missing)} not_subscribed={len(_not_subscribed)}', flush=True)

    _segs = ws_segments or {}

    # Subscribe any never-seen tokens to the WS so the *next* poll resolves
    # straight from ltp_map (in-memory, no network round trip, no rate limit)
    # instead of hitting Dhan's REST endpoint again. This is fire-and-forget —
    # ticks arrive asynchronously, so it can't help resolve THIS call, but it's
    # what makes repeated polling for the same legs converge to near-zero
    # latency instead of one REST call every poll forever.
    if _not_subscribed:
        try:
            new_by_segment: dict[str, list[str]] = {}
            for t in _not_subscribed:
                new_by_segment.setdefault(_segs.get(t, "NSE_FNO").upper(), []).append(t)
            for segment, tokens in new_by_segment.items():
                _dtm.subscribe_tokens(tokens, segment)
        except Exception:
            pass

    if not missing:
        print('[DEBUG TRACE] get_broker_rest_quotes nothing missing after WS pass — returning', flush=True)
        return _fill_last_good(result)

    # Serve from REST cache to avoid 429 rate limit
    import time as _tc
    _cache_now = _tc.time()
    still_missing = []
    for t in missing:
        cached = _REST_QUOTE_CACHE.get(t)
        if cached and (_cache_now - cached[0]) < _REST_QUOTE_CACHE_TTL:
            result[t] = cached[1]
        else:
            still_missing.append(t)
    print(f'[DEBUG TRACE] get_broker_rest_quotes REST-cache filled {len(missing) - len(still_missing)}/{len(missing)}, '
          f'still_missing={len(still_missing)}', flush=True)
    missing = still_missing

    if not missing:
        return _fill_last_good(result)

    def _locked_dispatch(_missing: list[str]) -> None:
        # Delegates to the shared coalescing dispatcher (see
        # _dispatch_dhan_quotes_full's docstring) — this is what lets a
        # DhanAdapter.quote() (MPP depth) call for the same token, arriving
        # around the same moment, reuse this fetch instead of firing its own
        # separate Dhan REST call.
        _dispatch_dhan_quotes_full(_missing, ws_segments, db, handicap_ms, result)

    if not blocking:
        # Fire-and-forget: warm _LAST_GOOD_QUOTE/_REST_QUOTE_CACHE for the
        # *next* call, but this call answers now with whatever's already
        # available (WS ticks / last-good / short REST cache) — a read-only
        # display caller (positions list) must not pay the blocking-retry
        # cost (up to ~4s, see dhan_quote_post_blocking's retry loop) on
        # every single poll just because a handful of its tokens haven't
        # been priced by Dhan's rate-gated REST endpoint yet.
        print(f'[DEBUG TRACE] get_broker_rest_quotes blocking=False — returning now with best-effort '
              f'data, dispatching {len(missing)} tokens on a background thread', flush=True)
        threading.Thread(
            target=_locked_dispatch, args=(missing,), daemon=True, name='dhan_quote_bg_dispatch',
        ).start()
        return _fill_last_good(result)

    _locked_dispatch(missing)

    result = _fill_last_good(result)
    still_unpriced = [t for t in token_ids if not result.get(t, {}).get("ltp")]
    if still_unpriced:
        from features.telegram_notifier import notify_admin
        notify_admin(
            'ltp_fetch_error',
            f'{len(still_unpriced)} token(s) have no LTP after REST fallback and no cached last-good price',
            {'tokens': ','.join(still_unpriced[:10])},
        )
    return result


def _dispatch_dhan_quotes(
    missing: list[str],
    ws_segments: dict[str, str] | None,
    db,
    handicap_ms: float,
    result: dict[str, dict],
) -> None:
    """
    Actual Dhan /marketfeed/quote REST dispatch for tokens with no fresher
    source. Extracted from get_broker_rest_quotes so it can be called only
    while the caller holds the per-account lock from _get_dhan_send_lock() —
    see _DHAN_QUOTE_SEND_LOCKS' docstring for why, and _dispatch_dhan_quotes_full
    for the coalescing wrapper that's now the intended entry point. Mutates
    `result` in place; the caller reads it back from its own reference, so
    this returns nothing.
    """
    _segs = ws_segments or {}

    # Group by segment dynamically (not just NSE_FNO/BSE_FNO) so a caller can
    # fold IDX_I (index/spot) tokens into this same batch — one Dhan REST call
    # covering every leg + the underlying's spot price, instead of a separate
    # sequential call per segment (which is what previously forced a blind
    # sleep between them to dodge back-to-back 429s).
    missing_by_segment: dict[str, list[str]] = {}
    for t in missing:
        missing_by_segment.setdefault(_segs.get(t, "NSE_FNO").upper(), []).append(t)

    try:
        cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
        access_token = str(cfg.get("access_token") or "").strip()
        client_id    = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
        if not access_token:
            return

        def _to_int(tok: str) -> int | None:
            """Strip exchange prefix and convert to int: 'NSE_54808' → 54808."""
            n = tok.split("_", 1)[-1] if "_" in tok else tok
            try:
                return int(n)
            except (ValueError, TypeError):
                return None

        # Build reverse map: numeric_str → original prefixed token (e.g. "54808" → "NSE_54808")
        _numeric_to_original: dict[str, str] = {}
        for t in missing:
            n = t.split("_", 1)[-1] if "_" in t else t
            _numeric_to_original.setdefault(n, t)

        # Dhan caps /marketfeed/quote at ~1000 ids per segment per request.
        # A caller pooling tokens across many sessions/strategies (see
        # live_quote_socket.py's hub-wide union) can realistically exceed
        # that, and one oversized request body either gets rejected outright
        # or silently truncated — chunk every segment to _BATCH and issue one
        # request per chunk-index, packing all segments for that index into
        # the same request (Dhan's cap is per-segment, not per-request, so
        # this still covers every segment in as few round trips as possible).
        _BATCH = 500
        _max_len = max((len(ids) for ids in missing_by_segment.values()), default=0)
        _num_batches = (_max_len + _BATCH - 1) // _BATCH if _max_len else 0

        # Tokens with no _LAST_GOOD_QUOTE fallback yet — for them a skipped
        # call means this row renders ltp=0 to the user, not "serve slightly-
        # stale cache". A steady-state refresh for already-known tokens can
        # safely skip-on-busy (WS/cache already has a real price), but the
        # first-ever fetch for a chain must wait for its rate-gate slot
        # instead of giving up, same reasoning as dhan_quote_post_blocking's
        # docstring. Without this, switching to a rarely-viewed expiry while
        # another chain is actively polling (and thus usually holding the
        # shared 1-req/sec slot) reliably lost the race and showed ltp=0.
        #
        # Checked against _LAST_GOOD_QUOTE, NOT the subscription-marker sets
        # (_not_subscribed / chain_subscribed_tokens) — option_leg_prewarm.py
        # and dhan_ticker's index-chain prewarm mark a token "subscribed" the
        # moment warm_chain_tokens() is called, well before any real WS tick
        # has actually arrived for it. A "subscribed but never ticked" token
        # (routine for SENSEX's less-liquid strikes, especially while the
        # main/chain WS connection is mid-reconnect) used to read as "already
        # seen" here and take the skip-on-busy path — so a single busy rate-
        # gate moment left it at ltp=0 with nothing to fall back on, exactly
        # like a genuinely never-seen token, just without the guaranteed-wait
        # protection this check exists to give it.
        _has_never_seen = any(t not in _LAST_GOOD_QUOTE for t in missing)
        print(f'[DEBUG TRACE] get_broker_rest_quotes missing={len(missing)} num_batches={_num_batches} '
              f'has_never_seen={_has_never_seen} (blocking={"yes" if _has_never_seen else "no (skip-on-busy)"}) '
              f'segments={list(missing_by_segment.keys())}', flush=True)

        for _batch_idx in range(_num_batches):
            req_body: dict = {
                segment: [
                    v for t in ids[_batch_idx * _BATCH:(_batch_idx + 1) * _BATCH]
                    if t and (v := _to_int(t)) is not None
                ]
                for segment, ids in missing_by_segment.items()
            }
            req_body = {segment: ids for segment, ids in req_body.items() if ids}
            if not req_body:
                continue

            # For the blocking (never-seen) path, a 429 here means OUR gate
            # thought a slot was free but Dhan's own server-side limit disagreed
            # — routinely the case when this process's Mongo-backed clock
            # (_claim_dhan_slot) isn't the same Mongo another process sharing
            # this same Dhan account (client_id) is coordinating against, e.g.
            # a local dev run pointed at local Mongo while production is live
            # against the identical Dhan account via its own Mongo's gate. The
            # two gates can't see each other, so a 429 from Dhan itself is the
            # only real signal — retry with a fresh wait instead of accepting
            # defeat, since "blocking" is supposed to guarantee eventual data,
            # not just guarantee we called wait_for_dhan_slot once.
            _max_attempts = 4 if _has_never_seen else 1
            resp = None
            for _attempt in range(_max_attempts):
                print(f'[DEBUG TRACE] get_broker_rest_quotes batch={_batch_idx} attempt={_attempt + 1}/{_max_attempts} '
                      f'calling {"dhan_quote_post_blocking" if _has_never_seen else "dhan_quote_post"} '
                      f'req_ids={sum(len(v) for v in req_body.values())}', flush=True)
                resp = (
                    dhan_quote_post_blocking(req_body, access_token, client_id, timeout=10.0, handicap_ms=handicap_ms)
                    if _has_never_seen
                    else dhan_quote_post(req_body, access_token, client_id, timeout=10.0)
                )
                if resp is not None and resp.status_code == 200:
                    break
                if resp is None:
                    print(f'[DEBUG TRACE] get_broker_rest_quotes batch={_batch_idx} attempt={_attempt + 1} resp=None '
                          f'(rate-gate busy, skip-on-busy call)', flush=True)
                    break
                print(f'[DEBUG TRACE] get_broker_rest_quotes batch={_batch_idx} attempt={_attempt + 1} '
                      f'resp.status_code={resp.status_code} body={resp.text[:200]!r}', flush=True)
                if _has_never_seen and _attempt + 1 < _max_attempts:
                    time.sleep(_DHAN_QUOTE_MIN_INTERVAL)

            if resp is None:
                # Globally throttled — some other caller in this process hit
                # Dhan within the last ~1.05s. Remaining batches (if any)
                # would hit the same gate immediately, so stop here rather
                # than spin through them for nothing — they, and this one,
                # fall back to last-good below; a later refresh cycle picks
                # up wherever this one left off.
                print(f'[DEBUG TRACE] get_broker_rest_quotes batch={_batch_idx} giving up (resp=None) '
                      f'— breaking, remaining tokens stay ltp=0/last-good', flush=True)
                break

            print(f'[DEBUG TRACE] get_broker_rest_quotes batch={_batch_idx} final resp.status_code={resp.status_code}', flush=True)
            if resp.status_code == 200:
                raw = resp.json()
                data = raw.get("data") or raw
                _rest_epoch = time.time()
                for exch in req_body.keys():
                    for tok, v in (data.get(exch) or {}).items():
                        if not isinstance(v, dict):
                            continue
                        ltp = float(v.get("last_price") or 0)
                        oi  = int(v.get("oi") or 0)
                        vol = int(v.get("volume") or 0)
                        # Dhan occasionally returns a nonsensical last_price for a
                        # contract that has zero OI and zero volume (verified against
                        # Dhan's raw REST response directly — e.g. two completely
                        # different far-dated SENSEX strikes both came back with the
                        # exact same implausible last_price while their real previous
                        # closes differed by 100x). oi==0 and volume==0 together only
                        # happens for contracts nobody has traded/opened a position in
                        # today — a genuine trade always bumps volume immediately and
                        # OI same-day, so this combination is a safe "no real LTP yet"
                        # signal, same principle the Kite path already applies (see
                        # _fetch_full_chain_from_kite's "do NOT fall back to ohlc.close"
                        # comment). Blindly trusting the broker's raw last_price here
                        # was feeding garbage premiums into select_strike_live's strike
                        # selection (e.g. PremiumRange/ClosestPremium), not just the UI.
                        if oi <= 0 and vol <= 0:
                            ltp = 0.0
                        tok_str = str(tok)
                        for _key in (tok_str, _numeric_to_original.get(tok_str, tok_str)):
                            existing = result.get(_key, {"ltp": 0, "oi": 0})
                            entry = {
                                "ltp": ltp if ltp > 0 else existing["ltp"],
                                "oi":  oi  if oi  > 0 else existing["oi"],
                            }
                            result[_key] = entry
                            _REST_QUOTE_CACHE[_key] = (_rest_epoch, entry)
                            if entry["ltp"] > 0:
                                _LAST_GOOD_QUOTE[_key] = entry
                        # Dhan's /marketfeed/quote response already carries depth + ohlc.close
                        # for every token in this same payload — get_broker_rest_depth wants
                        # exactly that (bid/ask/prev_close), and used to always fire its own
                        # second identical REST call (same endpoint, same token batch, same
                        # rate-gate slot) just to re-fetch what this call already received and
                        # discarded. Stashing it into the same _REST_DEPTH_CACHE that function
                        # already checks first means a depth call landing within
                        # _REST_DEPTH_CACHE_TTL of this one (the normal case — both fire back to
                        # back inside the same _fetch_full_chain_from_dhan pass) now finds a warm
                        # cache and skips its REST round trip + rate-gate wait entirely.
                        _depth_block = v.get("depth") or {}
                        _buy_levels = _depth_block.get("buy") or []
                        _sell_levels = _depth_block.get("sell") or []
                        _depth_entry = {
                            "bid": float((_buy_levels[0] or {}).get("price") or 0) if _buy_levels else 0.0,
                            "ask": float((_sell_levels[0] or {}).get("price") or 0) if _sell_levels else 0.0,
                            "prev_close": float((v.get("ohlc") or {}).get("close") or 0),
                        }
                        for _key in (tok_str, _numeric_to_original.get(tok_str, tok_str)):
                            _REST_DEPTH_CACHE[_key] = (_rest_epoch, _depth_entry)
                        # Full-fidelity shared cache — MULTI-level depth (with
                        # quantity per level), not just top-of-book, since MPP's
                        # _walk_depth_for_qty (live_order_manager.py) needs to
                        # walk past level 0 for an order bigger than the best
                        # price alone covers. This is the same Dhan response
                        # get_broker_rest_quotes already paid for — DhanAdapter.
                        # quote() (dhan_broker.py) reads this cache instead of
                        # making its own separate REST call for the same token.
                        _full_entry = {
                            "ltp": ltp, "oi": oi, "volume": vol,
                            "prev_close": float((v.get("ohlc") or {}).get("close") or 0),
                            "depth": {
                                "buy":  [{"price": float(lvl.get("price") or 0), "quantity": int(lvl.get("quantity") or 0)} for lvl in _buy_levels if float(lvl.get("price") or 0) > 0],
                                "sell": [{"price": float(lvl.get("price") or 0), "quantity": int(lvl.get("quantity") or 0)} for lvl in _sell_levels if float(lvl.get("price") or 0) > 0],
                            },
                        }
                        for _key in (tok_str, _numeric_to_original.get(tok_str, tok_str)):
                            _FULL_QUOTE_CACHE[_key] = (_rest_epoch, _full_entry)
            else:
                # Most commonly a 429 — Dhan rate-limits /marketfeed/quote to
                # roughly 1 req/sec per account, and any other open page/tab
                # polling the same broker can burn that allowance. Don't let a
                # rate-limited response wipe out tokens we've already priced —
                # fall through to the _LAST_GOOD_QUOTE backfill below instead.
                pass
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning("[BROKER REST QUOTES] %s", exc)
        from features.telegram_notifier import notify_admin
        notify_admin('ltp_fetch_error', f'_dispatch_dhan_quotes Dhan REST call failed: {exc}')


def _dhan_client_id_from_config(db) -> str:
    """Same account-resolution _dispatch_dhan_quotes already does internally —
    duplicated here (cheap Mongo find_one) only so the in-flight registry /
    send-lock keys are known BEFORE we decide whether to dispatch at all."""
    try:
        cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
        return str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
    except Exception:
        return ""


def _dispatch_dhan_quotes_full(
    missing: list[str],
    ws_segments: dict[str, str] | None,
    db,
    handicap_ms: float,
    result: dict[str, dict],
    client_id: str = "",
) -> None:
    """
    Coalescing entry point for the Dhan /marketfeed/quote dispatch — the ONE
    place every caller (get_broker_rest_quotes' LTP path, DhanAdapter.quote()'s
    bid/ask-with-quantity path) should go through instead of dispatching HTTP
    on their own. Mutates `result` in place with {"ltp","oi"} shape (matching
    _dispatch_dhan_quotes' existing contract) — callers that need the full
    depth read it back from _FULL_QUOTE_CACHE after this returns.

    Coalescing: a token another thread is already fetching (registered in
    _FULL_QUOTE_INFLIGHT[client_id]) is not re-requested here — this call
    waits on that fetch's Event and reads its result instead of dispatching a
    duplicate. Tokens nobody is currently fetching are claimed by this call
    (registered before _dispatch_dhan_quotes actually sends anything), so any
    other thread asking for the same token while this dispatch is in flight
    attaches to it rather than firing its own — this is what lets an MPP
    order's depth need and a chain-build's LTP need for the identical token,
    arriving milliseconds apart, collapse into one real REST call.
    """
    client_id = client_id or _dhan_client_id_from_config(db)
    _now = time.time()
    to_claim: list[str] = []
    wait_on: dict[str, threading.Event] = {}

    with _FULL_QUOTE_INFLIGHT_META:
        inflight_for_account = _FULL_QUOTE_INFLIGHT.setdefault(client_id, {})
        for t in missing:
            cached = _FULL_QUOTE_CACHE.get(t)
            if cached and (_now - cached[0]) < _FULL_QUOTE_CACHE_TTL:
                result[t] = {"ltp": cached[1].get("ltp", 0), "oi": cached[1].get("oi", 0)}
                print(f'[QUOTE_REUSE] token={t} source=FULL_QUOTE_CACHE', flush=True)
                continue
            existing_event = inflight_for_account.get(t)
            if existing_event is not None:
                wait_on[t] = existing_event
                continue
            ev = threading.Event()
            inflight_for_account[t] = ev
            to_claim.append(t)

    if wait_on:
        print(f'[QUOTE_INFLIGHT_REUSE] client={client_id or "-"} tokens={len(wait_on)}', flush=True)
        for t, ev in wait_on.items():
            ev.wait(timeout=15.0)
            cached = _FULL_QUOTE_CACHE.get(t)
            if cached:
                result[t] = {"ltp": cached[1].get("ltp", 0), "oi": cached[1].get("oi", 0)}
            else:
                last_good = _LAST_GOOD_QUOTE.get(t)
                if last_good:
                    result[t] = last_good

    if not to_claim:
        return

    try:
        with _get_dhan_send_lock(client_id):
            # Re-check under the lock — the claim above dedupes against other
            # threads racing this same function; the lock is the actual
            # serialization point for the real HTTP send (see
            # _DHAN_QUOTE_SEND_LOCKS' docstring).
            _lock_now = time.time()
            still_missing = [
                t for t in to_claim
                if not ((c := _FULL_QUOTE_CACHE.get(t)) and (_lock_now - c[0]) < _FULL_QUOTE_CACHE_TTL)
            ]
            if still_missing:
                print(f'[QUOTE_BATCH] client={client_id or "-"} requested_tokens={len(still_missing)} '
                      f'original={len(missing)} unique={len(to_claim) + len(wait_on)}', flush=True)
                _dispatch_dhan_quotes(still_missing, ws_segments, db, handicap_ms, result)
            for t in to_claim:
                if t not in result:
                    cached = _FULL_QUOTE_CACHE.get(t)
                    if cached:
                        result[t] = {"ltp": cached[1].get("ltp", 0), "oi": cached[1].get("oi", 0)}
    finally:
        with _FULL_QUOTE_INFLIGHT_META:
            inflight_for_account = _FULL_QUOTE_INFLIGHT.get(client_id) or {}
            for t in to_claim:
                ev = inflight_for_account.pop(t, None)
                if ev is not None:
                    ev.set()


_REST_DEPTH_CACHE: dict[str, tuple[float, dict]] = {}  # token → (epoch, {"bid","ask","prev_close"})
_REST_DEPTH_CACHE_TTL = 3.0  # seconds — matches _REST_QUOTE_CACHE_TTL / dhan rate gate cadence

# Tokens currently being fetched by a background depth thread (see
# get_broker_rest_depth). Without this, every caller that misses the depth
# cache spawns its own background fetch for the same tokens — under the
# live-greeks-chain WS broadcaster's own 2s poll cadence (shorter than the 3s
# depth cache TTL, so it almost always misses), that's a new redundant thread
# queuing on the shared 1 req/sec Dhan rate gate every ~2s, each one further
# delaying every other one instead of the fetch converging. This dedupes so
# only the first caller for a given batch of tokens actually fetches; anyone
# else just gets 0/last-cached until that fetch lands.
_DEPTH_FETCH_INFLIGHT: set[str] = set()
_DEPTH_FETCH_INFLIGHT_LOCK = threading.Lock()


def _apply_dhan_depth_response(resp, req_body: dict, numeric_to_original: dict[str, str]) -> None:
    """Parse a Dhan /marketfeed/quote response into _REST_DEPTH_CACHE — shared by
    get_broker_rest_depth's sync path (cache already warm) and its async
    background-fetch path (see get_broker_rest_depth's docstring)."""
    if resp is None or resp.status_code != 200:
        return
    raw = resp.json()
    data = raw.get("data") or raw
    _epoch = time.time()
    for exch in req_body.keys():
        for tok, v in (data.get(exch) or {}).items():
            if not isinstance(v, dict):
                continue
            depth = v.get("depth") or {}
            buy_levels = depth.get("buy") or []
            sell_levels = depth.get("sell") or []
            bid = float((buy_levels[0] or {}).get("price") or 0) if buy_levels else 0.0
            ask = float((sell_levels[0] or {}).get("price") or 0) if sell_levels else 0.0
            prev_close = float((v.get("ohlc") or {}).get("close") or 0)
            tok_str = str(tok)
            entry = {"bid": bid, "ask": ask, "prev_close": prev_close}
            for _key in (tok_str, numeric_to_original.get(tok_str, tok_str)):
                _REST_DEPTH_CACHE[_key] = (_epoch, entry)


def _fetch_dhan_depth_async(
    req_body: dict,
    access_token: str,
    client_id: str,
    numeric_to_original: dict[str, str],
    inflight_keys: list[str],
    handicap_ms: float = 0.0,
) -> None:
    """Background-thread body for get_broker_rest_depth's cache-miss case — waits
    for the shared rate-gate slot and fetches, off the request thread."""
    try:
        resp = dhan_quote_post_blocking(req_body, access_token, client_id, timeout=10.0, handicap_ms=handicap_ms)
        _apply_dhan_depth_response(resp, req_body, numeric_to_original)
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning("[BROKER REST DEPTH async] %s", exc)
    finally:
        with _DEPTH_FETCH_INFLIGHT_LOCK:
            _DEPTH_FETCH_INFLIGHT.difference_update(inflight_keys)


def get_broker_ws_depth(token_ids: list[str]) -> dict[str, dict]:
    """
    WS-first depth lookup — {token_str: {"bid", "ask", "prev_close"}} straight
    from broker_ticker_manager's bid_map/ask_map/prev_close_map, no REST, no
    rate gate. Populated by dhan_ticker.py's _handle_binary (main/live-position
    connection) and _handle_chain_binary (chain-feed pool — as of the
    option-chain latency fix, both subscribe REQ_FULL_SUB, so any token
    that's actually ticking has this in-memory, same as ltp_map already does
    for LTP). Returns only tokens with a real bid or ask present; callers
    should fall back to get_broker_rest_depth for whatever's missing (a chain
    that's only been open a moment, before its first Full packet lands).
    """
    if _active_broker() != 'dhan':
        return {}
    _dtm = broker_ticker_manager
    ws_bid, ws_ask, ws_prev_close = _dtm.bid_map, _dtm.ask_map, _dtm.prev_close_map
    result: dict[str, dict] = {}
    for t in token_ids:
        bid = float(ws_bid.get(t) or 0)
        ask = float(ws_ask.get(t) or 0)
        if bid > 0 or ask > 0:
            result[t] = {"bid": bid, "ask": ask, "prev_close": float(ws_prev_close.get(t) or 0)}
    return result


def get_broker_rest_depth(
    token_ids: list[str],
    db,
    ws_segments: dict[str, str] | None = None,
    handicap_ms: float = 0.0,
) -> dict[str, dict]:
    """
    REST fallback for {token_str: {"bid": float, "ask": float, "prev_close":
    float}} — top-of-book depth + previous day's close premium. The option-
    chain warming pool now subscribes REQ_FULL_SUB (see dhan_ticker.py's
    _send_chain_subscribe and _handle_chain_binary), so for any token that's
    actually flowing ticks, bid/ask/prev_close already live in
    broker_ticker_manager.bid_map/ask_map/prev_close_map — check those FIRST
    (same WS-first pattern get_broker_rest_quotes already uses for LTP/OI).
    This function is the fallback for tokens that aren't there yet: a chain
    just opened this second, before its first Full packet has arrived.
    Kite: returns {} — no depth wiring for that broker yet.

    Cache hits return synchronously as before. A cache MISS no longer blocks
    the caller on Dhan's REST round trip (rate-gate wait + ~300-550ms HTTP,
    was the single biggest chunk of /live-greeks-chain's cold-chain latency —
    see the option-chain latency investigation this fixes) — it now returns
    whatever's cached (0 for a token nobody's ever fetched depth for) and
    kicks the fetch off in a background thread instead. This is safe
    specifically *because* get_broker_rest_depth has exactly one caller
    (_fetch_full_chain_from_dhan, a read-only chain display) and depth is
    purely cosmetic (bid/ask columns) — nothing here gates order placement
    the way get_broker_rest_quotes' LTP does, so a token showing bid=ask=0 for
    one push cycle is an acceptable trade for an instant response; the next
    live-greeks-chain WS push (~2s later, see live_greeks_chain_socket.py)
    picks up the now-warm cache same as any other refresh.
    """
    if _active_broker() != 'dhan':
        return {}

    result: dict[str, dict] = {}
    now = time.time()
    missing = []
    for t in token_ids:
        cached = _REST_DEPTH_CACHE.get(t)
        if cached and (now - cached[0]) < _REST_DEPTH_CACHE_TTL:
            result[t] = cached[1]
        else:
            missing.append(t)
    if not missing:
        return result

    # Only fetch tokens no other in-flight background thread is already
    # fetching (see _DEPTH_FETCH_INFLIGHT's docstring) — everyone else just
    # gets 0/last-cached for this pass and picks up the real value once that
    # fetch lands and populates _REST_DEPTH_CACHE.
    with _DEPTH_FETCH_INFLIGHT_LOCK:
        to_fetch = [t for t in missing if t not in _DEPTH_FETCH_INFLIGHT]
        _DEPTH_FETCH_INFLIGHT.update(to_fetch)
    if not to_fetch:
        return result

    _segs = ws_segments or {}

    def _to_int(tok: str) -> int | None:
        n = tok.split("_", 1)[-1] if "_" in tok else tok
        try:
            return int(n)
        except (ValueError, TypeError):
            return None

    _numeric_to_original: dict[str, str] = {}
    for t in to_fetch:
        n = t.split("_", 1)[-1] if "_" in t else t
        _numeric_to_original.setdefault(n, t)

    missing_by_segment: dict[str, list[str]] = {}
    for t in to_fetch:
        missing_by_segment.setdefault(_segs.get(t, "NSE_FNO").upper(), []).append(t)

    try:
        cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
        access_token = str(cfg.get("access_token") or "").strip()
        client_id    = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
        if not access_token:
            with _DEPTH_FETCH_INFLIGHT_LOCK:
                _DEPTH_FETCH_INFLIGHT.difference_update(to_fetch)
            return result

        # Dhan caps /marketfeed/quote at ~1000 ids per segment per request —
        # same chunking as get_broker_rest_quotes above.
        _BATCH = 500
        _max_len = max((len(ids) for ids in missing_by_segment.values()), default=0)
        _num_batches = (_max_len + _BATCH - 1) // _BATCH if _max_len else 0

        for _batch_idx in range(_num_batches):
            batch_original_ids: list[str] = [
                t for ids in missing_by_segment.values()
                for t in ids[_batch_idx * _BATCH:(_batch_idx + 1) * _BATCH]
            ]
            req_body: dict = {
                segment: [
                    v for t in ids[_batch_idx * _BATCH:(_batch_idx + 1) * _BATCH]
                    if t and (v := _to_int(t)) is not None
                ]
                for segment, ids in missing_by_segment.items()
            }
            req_body = {segment: ids for segment, ids in req_body.items() if ids}
            if not req_body:
                with _DEPTH_FETCH_INFLIGHT_LOCK:
                    _DEPTH_FETCH_INFLIGHT.difference_update(batch_original_ids)
                continue

            threading.Thread(
                target=_fetch_dhan_depth_async,
                args=(req_body, access_token, client_id, _numeric_to_original, batch_original_ids, handicap_ms),
                daemon=True,
                name="dhan_depth_fetch",
            ).start()
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning("[BROKER REST DEPTH] %s", exc)
        with _DEPTH_FETCH_INFLIGHT_LOCK:
            _DEPTH_FETCH_INFLIGHT.difference_update(to_fetch)

    return result


def get_broker_oi_map(
    token_ids: list[str],
    db,
    ws_segments: dict[str, str] | None = None,
) -> dict[str, int]:
    """Backward-compat wrapper — returns only OI. Use get_broker_rest_quotes for LTP+OI."""
    quotes = get_broker_rest_quotes(token_ids, db, ws_segments)
    return {t: v["oi"] for t, v in quotes.items() if v["oi"] > 0}



def get_broker_credentials() -> tuple[str, str]:
    """(api_key, access_token) for Kite  |  (client_id, access_token) for Dhan."""
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import get_common_credentials  # type: ignore
        return get_common_credentials()
    from features.kite_broker_ws import get_common_credentials  # type: ignore
    return get_common_credentials()


def get_broker_api_key() -> str:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import get_common_api_key  # type: ignore
        return get_common_api_key()
    from features.kite_broker_ws import get_common_api_key  # type: ignore
    return get_common_api_key()


def broker_is_configured() -> bool:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import is_configured  # type: ignore
        return is_configured()
    from features.kite_broker_ws import is_configured  # type: ignore
    return is_configured()


def load_broker_credentials_from_db(db) -> bool:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import load_credentials_from_db  # type: ignore
        return load_credentials_from_db(db)
    from features.kite_broker_ws import load_credentials_from_db  # type: ignore
    return load_credentials_from_db(db)


def set_broker_credentials(key: str, access_token: str) -> None:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import set_common_credentials  # type: ignore
        set_common_credentials(key, access_token)
    else:
        from features.kite_broker_ws import set_common_credentials  # type: ignore
        set_common_credentials(key, access_token)


def save_broker_access_token(db, access_token: str) -> None:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import save_access_token_to_db  # type: ignore
        save_access_token_to_db(db, access_token)
    else:
        from features.kite_broker_ws import save_access_token_to_db  # type: ignore
        save_access_token_to_db(db, access_token)


def save_broker_credentials_to_db(db, key: str, access_token: str) -> None:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import save_credentials_to_db  # type: ignore
        save_credentials_to_db(db, key, access_token)
    else:
        from features.kite_broker_ws import save_credentials_to_db  # type: ignore
        save_credentials_to_db(db, key, access_token)


def get_broker_ws_login_url() -> str:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import get_login_url  # type: ignore
        return get_login_url()
    from features.kite_broker_ws import get_login_url  # type: ignore
    return get_login_url()


def broker_generate_access_token(request_token: str) -> str:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import generate_access_token  # type: ignore
        return generate_access_token(request_token)
    from features.kite_broker_ws import generate_access_token  # type: ignore
    return generate_access_token(request_token)


def broker_validate_access_token(access_token: str = '') -> bool:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import validate_access_token  # type: ignore
        return validate_access_token(access_token)
    from features.kite_broker_ws import validate_access_token  # type: ignore
    return validate_access_token(access_token)


def broker_extract_instrument_tokens(positions: list[dict]) -> list[int]:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import extract_instrument_tokens  # type: ignore
        return extract_instrument_tokens(positions)
    from features.kite_broker_ws import extract_instrument_tokens  # type: ignore
    return extract_instrument_tokens(positions)


def broker_register_user_tokens(user_id: str, tokens: list) -> bool:
    if broker_ticker_manager._central is not None:
        # Central-tick mode: subscribing on the local per-process ticker is a
        # no-op (it's never started here) — POST to the hub via the proxy so
        # the real broker WS actually subscribes these tokens.
        str_ids = [str(t) for t in (tokens or []) if t]
        if str_ids:
            broker_ticker_manager.subscribe_tokens(str_ids)
        return True
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import register_user_tokens  # type: ignore
        return register_user_tokens(user_id, tokens)
    from features.kite_broker_ws import register_user_tokens  # type: ignore
    return register_user_tokens(user_id, tokens)


def broker_unregister_user(user_id: str) -> None:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import unregister_user  # type: ignore
        unregister_user(user_id)
    else:
        from features.kite_broker_ws import unregister_user  # type: ignore
        unregister_user(user_id)


def broker_refresh_user_tokens(user_id: str, new_tokens: list) -> bool:
    if broker_ticker_manager._central is not None:
        return broker_register_user_tokens(user_id, new_tokens)
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import refresh_user_tokens  # type: ignore
        return refresh_user_tokens(user_id, new_tokens)
    from features.kite_broker_ws import refresh_user_tokens  # type: ignore
    return refresh_user_tokens(user_id, new_tokens)


def broker_add_tick_listener(listener) -> bool:
    if broker_ticker_manager._central is not None:
        broker_ticker_manager.add_tick_listener(listener)
        return True
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import add_tick_listener  # type: ignore
        return add_tick_listener(listener)
    from features.kite_broker_ws import add_tick_listener  # type: ignore
    return add_tick_listener(listener)


def broker_remove_tick_listener(listener) -> None:
    if broker_ticker_manager._central is not None:
        broker_ticker_manager.remove_tick_listener(listener)
        return
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import remove_tick_listener  # type: ignore
        remove_tick_listener(listener)
    else:
        from features.kite_broker_ws import remove_tick_listener  # type: ignore
        remove_tick_listener(listener)


def broker_wait_for_tokens_ltp(
    tokens: list,
    timeout_seconds: float = 2.0,
) -> dict[str, float]:
    if broker_ticker_manager._central is not None:
        import time as _time
        str_toks = [str(t) for t in (tokens or []) if t]
        if not str_toks:
            return {}
        deadline = _time.monotonic() + timeout_seconds
        while _time.monotonic() < deadline:
            ltp_map = broker_ticker_manager.ltp_map
            if all(ltp_map.get(t) for t in str_toks):
                return {t: float(ltp_map[t]) for t in str_toks if ltp_map.get(t)}
            _time.sleep(0.05)
        ltp_map = broker_ticker_manager.ltp_map
        return {t: float(ltp_map[t]) for t in str_toks if ltp_map.get(t)}
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import wait_for_tokens_ltp  # type: ignore
        return wait_for_tokens_ltp(tokens, timeout_seconds)
    from features.kite_broker_ws import wait_for_tokens_ltp  # type: ignore
    return wait_for_tokens_ltp(tokens, timeout_seconds)


def broker_stop_all() -> None:
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import stop_all  # type: ignore
        stop_all()
    else:
        from features.kite_broker_ws import stop_all  # type: ignore
        stop_all()


# ── REST client / OAuth ───────────────────────────────────────────────────────

def get_broker_rest_client_with_token(access_token: str):
    """
    Return a broker REST client pre-configured with a specific access_token.
    Kite: KiteConnect(api_key).set_access_token(token)
    Dhan: dhanhq.dhanhq(client_id, token)
    """
    if _active_broker() == 'dhan':
        try:
            from features.dhan_broker_ws import get_common_api_key  # type: ignore
            import dhanhq  # type: ignore
            client_id = get_common_api_key() or ''
            return dhanhq.dhanhq(client_id, str(access_token or '').strip())
        except Exception:
            return None
    from features.kite_broker import get_kite_instance  # type: ignore
    return get_kite_instance(access_token)


def broker_get_login_url() -> str:
    # No Dhan-active gate here: Dhan doesn't use this OAuth redirect flow at
    # all (it has its own consent-link flow), so these three functions are
    # only ever exercised for Kite — gating them on "is Dhan the globally
    # active market-data broker" only broke a user's ability to log into
    # their own Kite account whenever Dhan happened to be active elsewhere.
    from features.kite_broker import get_login_url  # type: ignore
    return get_login_url()


def broker_generate_session(request_token: str):
    from features.kite_broker import generate_session  # type: ignore
    return generate_session(request_token)


def save_broker_session(db, broker_doc_id: str, session: dict) -> None:
    from features.kite_broker import save_kite_session  # type: ignore
    save_kite_session(db, broker_doc_id, session)


def get_stored_broker_access_token(db) -> str:
    if _active_broker() == 'dhan':
        try:
            raw = db._db if hasattr(db, '_db') else db
            cfg = raw['kite_market_config'].find_one({'broker': 'dhan', 'enabled': True}) or {}
            return str(cfg.get('access_token') or '').strip()
        except Exception:
            return ''
    from features.kite_broker import get_stored_access_token  # type: ignore
    return get_stored_access_token(db)


# ── Broker-specific constants ─────────────────────────────────────────────────
# Lazy dicts/objects so the correct values are used regardless of when imported.

_KITE_INDEX_TOKENS: dict[str, int] = {
    'NIFTY': 256265, 'BANKNIFTY': 260105, 'SENSEX': 265,
    'FINNIFTY': 257801, 'MIDCPNIFTY': 288009, 'INDIA_VIX': 264969,
}
_DHAN_INDEX_TOKENS: dict[str, int] = {
    'NIFTY': 13, 'BANKNIFTY': 25, 'SENSEX': 51,
    'FINNIFTY': 27, 'MIDCPNIFTY': 11915, 'INDIA_VIX': 20225,
}


class _LazyBrokerTokenDict(dict):
    """
    Resolves to the active broker's index tokens on every access — NOT a
    load-once cache. _active_broker() is itself already cached (a single
    DB read, then a list lookup), so re-checking it here is cheap, and it
    closes a real failure mode: if this dict's first-ever access happened
    before _active_broker() had resolved to 'dhan' (e.g. a transient/early
    call), the old load-once version locked in Kite's token IDs for the
    rest of the process — every later caller would keep getting Kite
    security IDs fed into Dhan REST quote calls (NSE_FNO segment), which
    Dhan correctly rejects/returns empty for, with no obvious error.
    """
    def _load(self) -> None:
        self.clear()
        self.update(_DHAN_INDEX_TOKENS if _active_broker() == 'dhan' else _KITE_INDEX_TOKENS)

    def get(self, key, default=None):  # type: ignore[override]
        self._load(); return super().get(key, default)

    def __getitem__(self, key):
        self._load(); return super().__getitem__(key)

    def __contains__(self, key):  # type: ignore[override]
        self._load(); return super().__contains__(key)

    def __iter__(self):
        self._load(); return super().__iter__()

    def items(self):   self._load(); return super().items()    # type: ignore[override]
    def keys(self):    self._load(); return super().keys()     # type: ignore[override]
    def values(self):  self._load(); return super().values()   # type: ignore[override]


class _LazyVIXToken:
    """Scalar proxy for BROKER_VIX_TOKEN — resolves to correct value on first use."""
    def _val(self) -> int:
        return 20225 if _active_broker() == 'dhan' else 264969
    def __int__(self):          return self._val()
    def __index__(self):        return self._val()
    def __str__(self):          return str(self._val())
    def __repr__(self):         return repr(self._val())
    def __eq__(self, other):    return self._val() == other  # type: ignore[override]
    def __hash__(self):         return hash(self._val())
    def __format__(self, spec): return format(self._val(), spec)


BROKER_INDEX_TOKENS: dict = _LazyBrokerTokenDict()
BROKER_VIX_TOKEN         = _LazyVIXToken()
BROKER_CONFIG_COLLECTION: str = 'kite_market_config'


def get_broker_index_token(underlying: str) -> int:
    return BROKER_INDEX_TOKENS.get(str(underlying or '').strip().upper(), 0)


# ── Market data: instruments, expiries, contracts, quotes ─────────────────────
# Lazy imports prevent circular dependency with spot_atm_utils
# (spot_atm_utils imports broker_gateway for credentials + LTP).

def load_broker_instruments(force: bool = False) -> dict:
    if _active_broker() == 'dhan':
        from features.spot_atm_utils import _load_dhan_instruments  # type: ignore
        return _load_dhan_instruments(force=force)
    from features.spot_atm_utils import _load_kite_instruments  # type: ignore
    return _load_kite_instruments(force=force)


def get_broker_expiries(underlying: str, from_date: str, *, force_refresh: bool = False) -> list[str]:
    if _active_broker() == 'dhan':
        from features.spot_atm_utils import get_dhan_expiries  # type: ignore
        return get_dhan_expiries(underlying, from_date, force_refresh=force_refresh)
    from features.spot_atm_utils import get_kite_expiries  # type: ignore
    return get_kite_expiries(underlying, from_date, force_refresh=force_refresh)


def list_broker_option_contracts(underlying: str, expiry: str, *, force_refresh: bool = False) -> list[dict]:
    if _active_broker() == 'dhan':
        from features.spot_atm_utils import list_dhan_option_contracts  # type: ignore
        return list_dhan_option_contracts(underlying, expiry, force_refresh=force_refresh)
    from features.spot_atm_utils import list_kite_option_contracts  # type: ignore
    return list_kite_option_contracts(underlying, expiry, force_refresh=force_refresh)


def get_broker_chain_doc(underlying: str, expiry: str, strike: float, option_type: str) -> dict:
    if _active_broker() == 'dhan':
        from features.spot_atm_utils import get_dhan_chain_doc  # type: ignore
        return get_dhan_chain_doc(underlying, expiry, strike, option_type)
    from features.spot_atm_utils import get_kite_chain_doc  # type: ignore
    return get_kite_chain_doc(underlying, expiry, strike, option_type)


def fetch_broker_quotes_for_expiry(underlying: str, expiry: str) -> dict[str, float]:
    if _active_broker() == 'dhan':
        from features.spot_atm_utils import fetch_dhan_quotes_for_expiry  # type: ignore
        return fetch_dhan_quotes_for_expiry(underlying, expiry)
    from features.spot_atm_utils import fetch_kite_quotes_for_expiry  # type: ignore
    return fetch_kite_quotes_for_expiry(underlying, expiry)


def get_broker_rest_client(db=None):
    """
    Return a broker REST client configured from credentials.
    Kite: KiteConnect  |  Dhan: dhanhq instance
    """
    try:
        broker = _active_broker()
        if broker == 'dhan':
            from features.dhan_broker_ws import (  # type: ignore
                get_common_credentials, load_credentials_from_db,
            )
            if db is not None:
                load_credentials_from_db(db)
            client_id, access_token = get_common_credentials()
            if not client_id or not access_token:
                return None
            import dhanhq  # type: ignore
            return dhanhq.dhanhq(client_id, access_token)
        else:
            if db is not None:
                from features.kite_delta_chain import _get_kite_credentials  # type: ignore
                api_key, access_token = _get_kite_credentials(db)
            else:
                api_key, access_token = get_broker_credentials()
            if not api_key or not access_token:
                return None
            from kiteconnect import KiteConnect  # type: ignore
            kite = KiteConnect(api_key=api_key)
            kite.set_access_token(access_token)
            return kite
    except Exception:
        return None


# ── Black-Scholes helpers (broker-agnostic math) ──────────────────────────────

def get_bs_helpers():
    """
    Returns (_calc_iv, _calc_greeks, _time_to_expiry,
             _RISK_FREE_RATE, _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD).
    Math is broker-agnostic — only data inputs differ per broker.
    """
    from features.kite_delta_chain import (  # type: ignore
        _calc_iv, _calc_greeks, _time_to_expiry,
        _RISK_FREE_RATE, _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD,
    )
    return (
        _calc_iv, _calc_greeks, _time_to_expiry,
        _RISK_FREE_RATE, _DIVIDEND_YIELDS, _DEFAULT_DIVIDEND_YIELD,
    )


def get_broker_credentials_from_db(db=None) -> tuple[str, str]:
    """
    (api_key/client_id, access_token) from in-memory cache or DB.
    """
    if _active_broker() == 'dhan':
        from features.dhan_broker_ws import (  # type: ignore
            get_common_credentials, load_credentials_from_db,
        )
        if db is not None:
            load_credentials_from_db(db)
        return get_common_credentials()
    from features.kite_delta_chain import _get_kite_credentials  # type: ignore
    return _get_kite_credentials(db)
