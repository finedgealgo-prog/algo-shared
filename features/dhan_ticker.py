"""
dhan_ticker.py
──────────────
Dhan HQ Live Market Feed WebSocket integration.

Auth: URL query params (NOT headers, NOT message)
  wss://api-feed.dhan.co?version=2&token={access_token}&clientId={user_id}&authType=2

Subscribe message (JSON, sent after connect):
  {"RequestCode": 15, "InstrumentCount": N, "InstrumentList": [...]}
  RequestCode 15 = Ticker (LTP only)  ← we use this
  RequestCode 17 = Quote (OHLC + LTP)
  RequestCode 21 = Full (depth + OI)

Binary response — LITTLE ENDIAN:
  Header (8 bytes):
    Byte 0      : feed_response_code  (uint8)
    Bytes 1-2   : message_length      (int16, LE)
    Byte 3      : exchange_segment    (int8)
    Bytes 4-7   : security_id         (int32, LE)
  Ticker payload (8 bytes, ResponseCode=2):
    Bytes 8-11  : LTP                 (float32, LE)
    Bytes 12-15 : last_trade_time     (int32,   LE)

Exchange segments:
  IDX_I = "IDX_I"   (0)   ← Indices
  NSE_FNO = "NSE_FNO" (2) ← F&O options
"""

from __future__ import annotations

import json
import struct
import threading
import time
import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

from features.live_tick_dispatcher import live_tick_dispatcher
from features.nse_market_hours import nse_trade_date

logger = logging.getLogger(__name__)

ACTIVATION_MODE = "live"

DHAN_WS_BASE = "wss://api-feed.dhan.co"

# Subscribe request codes
REQ_TICKER_SUB   = 15   # LTP only
REQ_FULL_SUB     = 21   # Full: LTP + OI + depth (used for FNO options)
REQ_TICKER_UNSUB = 16

# Feed response codes (Dhan v2)
RESP_TICKER     = 2   # LTP + last_trade_time
RESP_QUOTE      = 4   # OHLC + LTP + volume etc.
RESP_OI         = 5   # OI Data — sent alongside subscriptions as separate packet
RESP_PREV_CLOSE = 6   # Previous close + previous day OI
RESP_FULL       = 8   # Full: LTP + LTQ + LTT + ATP + vol + OI + depth
RESP_DISCONNECT = 50

# Binary structs — LITTLE ENDIAN, all offsets from packet byte 0
# Header (8 bytes): uint8 + int16 + int8 + int32
_HDR = struct.Struct('<BhbI')

# LTP: offset 8, float32 — same position in Ticker, Quote, Full packets
_TICKER_LTP = struct.Struct('<f')

# Ticker only: last_trade_time at offset 12, int32 (uint)
_TICKER_LTT = struct.Struct('<I')

# OI Data Packet (RESP_OI=5): OI at offset 8, int32 (right after header)
_OI_PKT = struct.Struct('<I')       # offset 8, size 4

# Full Packet (RESP_FULL=8) — Dhan v2 official layout:
#   offset 8:  LTP           float32  (4)
#   offset 12: LTQ           int16    (2)  ← 2 bytes, not 4!
#   offset 14: LTT           int32    (4)
#   offset 18: ATP           float32  (4)
#   offset 22: Volume        int32    (4)
#   offset 26: Sell Qty      int32    (4)
#   offset 30: Buy Qty       int32    (4)
#   offset 34: OI            int32    (4)  ← bytes 35-38 (1-indexed)
#   offset 38: OI Day High   int32    (4)
#   offset 42: OI Day Low    int32    (4)
#   offset 46: Open          float32  (4)
#   offset 50: Close         float32  (4)
#   offset 54: High          float32  (4)
#   offset 58: Low           float32  (4)
#   offset 62: Market Depth  100 bytes
_FULL_OI = struct.Struct('<I')       # offset 34, size 4 (OI in Full packet, uint32)

# Level-0 (best bid/ask) of the Full packet's market depth block, offset 62 — verified
# against docs.dhanhq.co/api/v2/guides/live-market-feed's exact byte layout:
#   offset 62: Bid Qty     int32   (4)
#   offset 66: Ask Qty     int32   (4)
#   offset 70: Bid Orders  int16   (2)
#   offset 72: Ask Orders  int16   (2)
#   offset 74: Bid Price   float32 (4)
#   offset 78: Ask Price   float32 (4)
# Only level 0 (best bid/ask) is parsed — MPP pricing only ever needs the top of book,
# not the other 4 depth levels (bytes 82-161, still unparsed/unused).
_FULL_DEPTH_L0 = struct.Struct('<IIHHff')   # offset 62, size 20 (one depth level)

# ── Fallback hardcoded tokens (used only if DB is unreachable) ────────────────
_DHAN_SPOT_FALLBACK: dict[str, str] = {
    "13":    "NIFTY",
    "25":    "BANKNIFTY",
    "27":    "FINNIFTY",
    "51":    "SENSEX",
    "11915": "MIDCPNIFTY",
}
_DHAN_VIX_FALLBACK = "20225"

# Backward compat module-level names
DHAN_SPOT_TOKENS           = _DHAN_SPOT_FALLBACK
DHAN_INDIA_VIX_SECURITY_ID = _DHAN_VIX_FALLBACK
DHAN_SPOT_EXCHANGE          = "IDX_I"
DHAN_FO_EXCHANGE            = "NSE_FNO"
DHAN_MAX_TOKENS             = 5000
# Account ceiling is 5 connections total: 1 main (live) + up to 4 chain-feed pool
# connections (auto-opened as each fills up) = all 5 of Dhan's allowance used.
MAX_CHAIN_POOL_SIZE         = 4
# 2026-08-28 incident: a burst of warm_chain_tokens() calls (many running trades'
# distinct tokens crossing the 4500-headroom cap within one prewarm pass — see
# option_leg_prewarm.py) pushed 2-3 new chain-pool slots to open their FIRST
# WebSocket handshake back-to-back, zero gap between them. Dhan's server read that
# as a handshake burst from the same clientId/IP and returned 429 "Too many
# requests... client id is blocked". _run_chain_ws's existing reconnect backoff
# (5s doubling to 60s) only applies AFTER a disconnect — it does nothing for the
# very first connect of a newly-allocated slot, nor for several slots' first
# connects landing in the same instant. This stagger enforces a minimum gap
# between ANY two chain-feed handshake attempts (first connect or reconnect
# alike), instance-wide across the whole pool, closing that gap directly.
MIN_CHAIN_WS_CONNECT_STAGGER_SECONDS = 3.0

# A 429 handshake response means Dhan has already blocked this clientId/IP for some
# cooldown window it controls, not us — the plain exponential backoff below (5s doubling
# to a 60s cap) has no awareness of that and just keeps retrying every <=60s, hitting the
# still-blocked endpoint over and over and re-logging the identical 429 each time. Any
# reconnect loop that sees this specific error backs off this much longer instead, so it
# stops hammering Dhan while blocked and the log actually goes quiet until the block clears.
RATE_LIMIT_BACKOFF_SECONDS = 300.0

# How long the chain-feed retry loop waits before re-checking Dhan token validity
# (via the profile API) once it's found the token invalid/expired/missing — see
# _run_chain_ws. A stale token doesn't fix itself in 5s the way a dropped socket
# might, and dhan_totp_login.py's daily refresh is the only thing that ever makes
# it valid again, so this just needs to be short enough that the chain feed comes
# back up promptly after that refresh — not the short 5s reconnect ladder used for
# an otherwise-healthy connection that merely dropped.
INVALID_TOKEN_RECHECK_SECONDS = 60.0


def _is_rate_limited_error(error) -> bool:
    msg = str(error).lower()
    return "429" in msg or "client id is blocked" in msg or "too many requests" in msg


def _load_dhan_spot_tokens(db) -> tuple[dict[str, str], str]:
    """Load Dhan spot tokens from market_feed_tokens collection (broker=dhan)."""
    try:
        from features.market_feed_tokens import ensure_seeded, get_spot_tokens, get_vix_token
        ensure_seeded(db)
        spot    = get_spot_tokens(db, "dhan")
        vix_tok = get_vix_token(db, "dhan")
        return spot or _DHAN_SPOT_FALLBACK, vix_tok or _DHAN_VIX_FALLBACK
    except Exception as exc:
        logger.warning("[dhan_ticker] token load fallback: %s", exc)
        return _DHAN_SPOT_FALLBACK, _DHAN_VIX_FALLBACK


def _resolve_dhan_exchange_segments(security_ids: list[str]) -> dict[str, str]:
    """security_id → ws_segment ('NSE_FNO'/'BSE_FNO') from active_option_tokens.

    Without this, every incremental subscribe defaulted to NSE_FNO regardless
    of instrument — fine for NIFTY/BANKNIFTY (genuinely NSE_FNO) but wrong for
    SENSEX/BANKEX (BSE_FNO), so those legs silently never received ticks.

    Backed by active_option_tokens_cache's whole-collection, once-a-day snapshot
    (see that module's docstring) — resubscribes for the same handful of tokens
    fire repeatedly (every ~1s tick from live_monitor_socket's entry-trigger
    loop) while a strategy sits waiting to activate, and this collection only
    changes once/day, so re-querying Mongo for the same token every cycle was
    pure waste (see the active_option_tokens missing-index investigation this
    followed — this was one of the two hot repeat-query patterns found there).
    """
    try:
        from features.mongo_data import MongoData
        from features.active_option_tokens_cache import get_ws_segments_bulk
        db = MongoData()
        try:
            return get_ws_segments_bulk(db, "dhan", security_ids, DHAN_FO_EXCHANGE)
        finally:
            db.close()
    except Exception as exc:
        logger.warning("[dhan_ticker] exchange segment lookup error: %s", exc)
        return {}


def ensure_stock_spot_subscribed(underlying: str) -> None:
    """
    Resolve a stock symbol's Dhan NSE_EQ security ID and register it as a
    spot underlying on the live ticker, so its ticks start feeding spot_map
    (chart tick-by-tick updates) and option_chain_index_spot (the alert/
    webhook engine) the same way the 6 DB-seeded indices already do.

    No-ops if `underlying` is already a known spot underlying (index or a
    previously-registered stock) — cheap to call on every chart attach /
    alert poll. Reuses _get_dhan_equity_sec_id's 1hr-cached scrip-master CSV
    (execution_socket.py) instead of re-fetching/parsing it here.
    """
    ul = str(underlying or "").strip().upper()
    if not ul or ul in dhan_ticker_manager._active_spot_tokens.values():
        return
    try:
        from features.execution_socket import _get_dhan_equity_sec_id
        sec_id = _get_dhan_equity_sec_id(ul)
        if sec_id:
            dhan_ticker_manager.register_spot_underlying(sec_id, ul, exchange="NSE_EQ")
    except Exception as exc:
        logger.warning("[dhan_ticker] ensure_stock_spot_subscribed error underlying=%s: %s", ul, exc)


def _prewarm_equity_master() -> None:
    """Populate execution_socket's 1hr-cached equity-id CSV lookup at ticker
    startup, so ensure_stock_spot_subscribed's first real call (whichever
    stock a user attaches/alerts on first) doesn't block on the download."""
    try:
        from features.execution_socket import _get_dhan_fno_master, _FNO_MASTER_CACHE
        _get_dhan_fno_master()  # populates _FNO_MASTER_CACHE["equity_ids"] as a side effect
        equity_count = len(_FNO_MASTER_CACHE.get("equity_ids") or {})
        # print(f"[DHAN TICKER] equity scrip-master prewarmed equities={equity_count}")
    except Exception as exc:
        logger.warning("[dhan_ticker] equity scrip-master prewarm error: %s", exc)


class _DhanCompatTicker:
    """
    KiteTicker-compatible shim so existing code that calls
    ticker_manager._ticker.subscribe() / set_mode() works unchanged.
    Translates Kite-style integer tokens → Dhan string security IDs via
    active_option_tokens (broker=dhan), then delegates to dhan_ticker_manager.
    """
    MODE_LTP = "ltp"

    def __init__(self, manager: "_DhanTickerManager") -> None:
        self._mgr = manager

    def subscribe(self, tokens: list) -> None:
        str_ids = [str(t) for t in tokens if t]
        if not str_ids:
            return
        segment_by_id = _resolve_dhan_exchange_segments(str_ids)
        by_segment: dict[str, list[str]] = {}
        for sid in str_ids:
            by_segment.setdefault(segment_by_id.get(sid, DHAN_FO_EXCHANGE), []).append(sid)
        for segment, ids in by_segment.items():
            self._mgr.subscribe_tokens(ids, exchange=segment)

    def set_mode(self, mode, tokens: list) -> None:
        pass   # Dhan has no mode concept — all subscriptions are LTP

    def unsubscribe(self, tokens: list) -> None:
        pass   # not implemented for Dhan yet


class _DhanTickerManager:
    def __init__(self):
        self._ws              = None
        self._lock            = threading.Lock()
        self._stopped         = False
        self._rate_limited    = False  # set by _on_error when Dhan returns 429 — see RATE_LIMIT_BACKOFF_SECONDS
        self._listeners: list = []

        self.ltp_map:         dict[str, float] = {}
        self.ltp_ts_map:      dict[str, str]   = {}   # token → ISO timestamp of last tick received
        self.ltp_trade_ts_map: dict[str, int]  = {}   # token → Unix epoch of last actual trade
        self.oi_map:          dict[str, int]   = {}   # token → open interest (from Full packets)
        self.prev_close_map:  dict[str, float] = {}   # token → previous trading day's close (from RESP_PREV_CLOSE packets)
        # Best (level-0) bid/ask, from Full packets' market-depth block — see
        # _handle_binary's RESP_FULL branch (main connection, live positions)
        # and _handle_chain_binary's mirror of it (chain-feed pool, whole
        # option chains — also REQ_FULL_SUB as of the option-chain latency fix).
        self.bid_map:         dict[str, float] = {}
        self.ask_map:         dict[str, float] = {}
        # Quantity at that same level-0 bid/ask — unpacked alongside bid_map/ask_map from
        # the same Full-packet depth block, previously discarded. Lets MPP pricing know how
        # much qty is actually available at the top price instead of assuming it's enough.
        self.bid_qty_map:     dict[str, int]   = {}
        self.ask_qty_map:     dict[str, int]   = {}
        self.spot_map:        dict[str, float] = {}
        self.status:          str  = "stopped"
        self.error_msg:       str  = ""
        self.started_at:      str  = ""
        self.tick_count:      int  = 0
        self.subscribed_tokens: set[str] = set()
        self.token_labels: dict[str, str] = {}
        self._active_spot_tokens: dict[str, str] = dict(_DHAN_SPOT_FALLBACK)
        self._active_vix_token: str = _DHAN_VIX_FALLBACK
        # Every security ID ever subscribed via subscribe_tokens() (option legs,
        # and now stock spot underlyings) — sid -> exchange. subscribed_tokens
        # itself is never cleared across a reconnect, so subscribe_tokens()'s own
        # dedup check silently swallows a resend to a brand-new WS connection;
        # _on_open replays this dict directly (bypassing that dedup) so a
        # reconnect doesn't quietly stop ticks for anything subscribed after
        # the initial spot+vix set. See _run_ws's _on_open.
        self._dynamic_subscriptions: dict[str, str] = {}

        # Compatibility shim so code that does ticker_manager._ticker.subscribe() works
        self._ticker = _DhanCompatTicker(self)

        # ── Dedicated chain-warming connection POOL (2nd, 3rd, 4th...) ──────────
        # Dhan allows up to 5 WS connections/account, 5000 instruments each (see
        # https://dhanhq.co/docs/v2/live-market-feed/). Delta/premium-based entry
        # selection needs the WHOLE chain's LTP, not just the eventually-picked
        # strike — subscribing full chains here, on their own connection(s),
        # keeps that traffic fully isolated from the live trade-execution feed
        # (these connections never call dispatch_tick() or notify _listeners,
        # so they can never add latency to the SL/TP tick path). Ticks write
        # straight into the SAME self.ltp_map/ltp_ts_map already read by
        # get_broker_rest_quotes() — zero changes needed at the read side.
        #
        # When one chain connection's instrument count approaches the 5000 cap,
        # a NEW connection is opened automatically (up to MAX_CHAIN_POOL_SIZE),
        # so a single very active day (many underlyings/expiries touched across
        # users) never silently stops warming chains — it just grows the pool.
        # Account ceiling: 1 main (live) + up to 4 chain-feed = all 5 of Dhan's
        # account-wide connection allowance.
        self._chain_lock                     = threading.Lock()
        self._chain_stopped:   bool          = False
        self.chain_subscribed_tokens: set[str] = set()   # global dedup across the whole pool
        self._chain_pool: list[dict] = []   # [{ws, started, tokens_by_exchange, count}, ...]
        # See MIN_CHAIN_WS_CONNECT_STAGGER_SECONDS — shared across every pool-slot
        # thread of this one ticker manager instance.
        self._chain_ws_connect_lock          = threading.Lock()
        self._last_chain_ws_connect_attempt_at: float = 0.0
        self._user_id:      str = ""
        self._access_token: str = ""
        # Stashed by start() purely so _run_chain_ws's retry loop can re-read
        # kite_market_config on every reconnect attempt (see that method) —
        # not used anywhere else, and never a new/separate connection.
        self._db = None

    # ── public ────────────────────────────────────────────────────────────────

    def _validate_token(self, access_token: str) -> dict:
        """Call Dhan profile API to validate token and get user info."""
        try:
            import requests as _req
            resp = _req.get(
                "https://api.dhan.co/v2/profile",
                headers={"access-token": access_token, "Content-Type": "application/json"},
                timeout=10,
            )
            if resp.status_code == 200:
                data = resp.json()
                # print(
                    # f"[DHAN TICKER] Token valid ✓ "
                    # f"client_id={data.get('dhanClientId')} "
                    # f"token_validity={data.get('tokenValidity')} "
                    # f"active_segment={data.get('activeSegment')} "
                    # f"data_plan={data.get('dataPlan')} "
                    # f"data_validity={data.get('dataValidity')}"
                # )
                data_plan = str(data.get("dataPlan") or "").strip()
                if data_plan.lower() in ("deactive", "inactive", "na", ""):
                    # print(
                        # "[DHAN TICKER] WARNING: dataPlan is inactive — "
                        # "Live Market Feed WebSocket requires an active Dhan Data Plan. "
                        # "Subscribe at web.dhan.co → Data APIs"
                    # )
                    pass
                return {"ok": True, "profile": data}
            else:
                return {"ok": False, "message": f"Profile API {resp.status_code}: {resp.text[:200]}"}
        except Exception as exc:
            return {"ok": False, "message": f"Profile API error: {exc}"}

    def start(self, db) -> dict:
        with self._lock:
            if self.status == "running":
                return {"ok": False, "message": "Already running"}

            self._db = db
            cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True})
            if not cfg:
                self.status    = "error"
                self.error_msg = "No enabled dhan config in kite_market_config"
                # print("[DHAN TICKER START FAIL] reason=no_enabled_dhan_config")
                return {"ok": False, "message": self.error_msg}

            user_id      = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
            access_token = str(cfg.get("access_token") or "").strip()
            self._user_id      = user_id
            self._access_token = access_token

            if not user_id or not access_token:
                self.status    = "error"
                self.error_msg = "user_id or access_token missing in kite_market_config (broker=dhan)"
                # print("[DHAN TICKER START FAIL] reason=missing_credentials "
                      # f"has_user_id={bool(user_id)} has_token={bool(access_token)}")
                return {"ok": False, "message": self.error_msg}

            # Validate token + print user info
            validation = self._validate_token(access_token)
            if not validation["ok"]:
                self.status    = "error"
                self.error_msg = validation["message"]
                # print(f"[DHAN TICKER START FAIL] token_invalid: {self.error_msg}")
                return {"ok": False, "message": self.error_msg}

            # Load spot tokens from DB
            active_spot_tokens, active_vix_token = _load_dhan_spot_tokens(db)

            self.ltp_map            = {}
            self.ltp_ts_map         = {}
            self.ltp_trade_ts_map   = {}
            self.oi_map             = {}
            self.prev_close_map     = {}
            self.bid_map            = {}
            self.ask_map            = {}
            self.bid_qty_map        = {}
            self.ask_qty_map        = {}
            self.spot_map           = {}
            self.tick_count    = 0
            self._active_spot_tokens = dict(active_spot_tokens)
            self._active_vix_token   = active_vix_token
            # Start with spot + VIX only. Open-position sync after WS connect
            # adds active strategy option tokens on demand.
            self.subscribed_tokens = set(active_spot_tokens.keys()) | {active_vix_token}
            self.error_msg     = ""
            self._stopped      = False
            self.status        = "connecting"
            self.started_at    = datetime.now(timezone.utc).isoformat()

            # print(
                # f"[DHAN TICKER START] user_id={user_id} "
                # f"spot={len(active_spot_tokens)} options=0"
            # )

            threading.Thread(
                target=self._run_ws,
                args=(user_id, access_token, active_spot_tokens, active_vix_token, [], []),
                daemon=True,
                name="dhan_ticker_ws",
            ).start()

            # Pre-warm ALL expiry chains for index instruments (NIFTY, BANKNIFTY,
            # FINNIFTY, SENSEX, MIDCPNIFTY, BANKEX) so every user strategy —
            # weekly, next-weekly, monthly, next-monthly — reads from ltp_map
            # (in-memory dict, zero API calls) at execution time. Same always-on
            # pattern as AlgoTest's prices.algotest.in feed. Runs on the dedicated
            # chain-feed connection pool; never touches the live trade feed.
            threading.Thread(
                target=self._prewarm_index_chains,
                args=(db, sorted(set(active_spot_tokens.values()))),
                daemon=True,
                name="dhan_chain_prewarm",
            ).start()

            # Pre-warm the equity scrip-master CSV cache (ensure_stock_spot_
            # subscribed's resolver) so the FIRST stock any user charts/alerts
            # on this hour doesn't pay a several-second CSV download+parse cost
            # before its ticks start flowing — every stock after that already
            # reuses this same cache regardless of who warmed it.
            threading.Thread(
                target=_prewarm_equity_master,
                daemon=True,
                name="dhan_equity_master_prewarm",
            ).start()

            # Subscribe every F&O stock's spot (NSE_EQ) token up front — see
            # _prewarm_all_stock_spots' docstring for why spot-only, not full
            # chains. Runs after the equity-master thread is kicked off
            # above (same underlying CSV cache) but does its own resolve
            # calls rather than waiting on that thread, so a slow CSV
            # download doesn't block this from starting.
            threading.Thread(
                target=self._prewarm_all_stock_spots,
                args=(db,),
                daemon=True,
                name="dhan_stock_spot_prewarm",
            ).start()

        return {"ok": True, "message": "Dhan ticker starting"}

    def stop(self) -> dict:
        with self._lock:
            self._stopped = True
            if self._ws:
                try:
                    self._ws.close()
                except Exception:
                    pass
                self._ws = None
            self.status = "stopped"
        with self._chain_lock:
            self._chain_stopped = True
            for entry in self._chain_pool:
                ws = entry.get("ws")
                if ws:
                    try:
                        ws.close()
                    except Exception:
                        pass
                entry["ws"]      = None
                entry["started"] = False
        # print("[DHAN TICKER STOP]")
        return {"ok": True, "message": "stopped"}

    def restart(self, db) -> dict:
        self.stop()
        return self.start(db)

    def get_ltp(self, token: str) -> float | None:
        t = str(token or "")
        val = self.ltp_map.get(t)
        if val is not None:
            return val
        # Normalize exchange-prefixed token: "NSE_54808" → "54808"
        if "_" in t:
            numeric_t = t.split("_", 1)[-1]
            val = self.ltp_map.get(numeric_t)
            if val is not None:
                return val
        return None

    def get_ltp_with_ts(self, token: str) -> tuple[float | None, str | None]:
        """Return (ltp, received_at_ts) so callers can detect stale data."""
        t = str(token or "")
        return self.ltp_map.get(t), self.ltp_ts_map.get(t)

    def is_ltp_stale(self, token: str, max_age_seconds: int = 300) -> bool:
        """Return True if the last actual trade for this token is older than max_age_seconds."""
        import time as _time
        t = str(token or "")
        ltt = self.ltp_trade_ts_map.get(t)
        if not ltt:
            return True  # no trade time info = assume stale
        return (_time.time() - ltt) > max_age_seconds

    def get_spot(self, underlying: str) -> float | None:
        return self.spot_map.get(str(underlying or "").upper())

    def register_spot_underlying(self, security_id: str, underlying: str, exchange: str = "NSE_EQ") -> None:
        """
        Promote an arbitrary security ID (e.g. a stock's NSE_EQ id) to a spot
        underlying: from this point on, its ticks land in spot_map/
        spot_ticks_received exactly like the 6 DB-seeded indices already do
        (see the `if sid_str in self._active_spot_tokens` branch in
        _handle_binary), which is what feeds both the chart's tick-by-tick
        candle updates (live_quote_socket.py) and the alert/webhook engine
        (alert_checker.py via option_chain_index_spot). No-ops if this sid is
        already a known spot underlying.
        """
        sid = str(security_id or "").strip()
        ul = str(underlying or "").strip().upper()
        if not sid or not ul or sid in self._active_spot_tokens:
            return
        self._active_spot_tokens[sid] = ul
        self.subscribe_tokens([sid], exchange=exchange)

    def register_option_token(self, token: str, label: str = "") -> None:
        normalized = str(token or "").strip()
        if not normalized:
            return
        self.subscribed_tokens.add(normalized)
        if str(label or "").strip():
            self.token_labels[normalized] = str(label).strip()

    def add_tick_listener(self, listener) -> None:
        with self._lock:
            if listener not in self._listeners:
                self._listeners.append(listener)

    def remove_tick_listener(self, listener) -> None:
        with self._lock:
            self._listeners = [l for l in self._listeners if l is not listener]

    def get_status(self) -> dict:
        return {
            "status":     self.status,
            "tick_count": self.tick_count,
            "ltp_count":  len(self.ltp_map),
            "spot_map":   dict(self.spot_map),
            "started_at": self.started_at,
            "error":      self.error_msg,
            "broker":     "dhan",
            "chain_feed": {
                "pool_size":         len(self._chain_pool),
                "max_pool_size":     MAX_CHAIN_POOL_SIZE,
                "connections":       [
                    {"connected": e.get("ws") is not None, "tokens": e.get("count", 0)}
                    for e in self._chain_pool
                ],
                "subscribed_tokens": len(self.chain_subscribed_tokens),
                "cap_per_connection": DHAN_MAX_TOKENS,
            },
        }

    def add_listener(self, listener) -> None:
        with self._lock:
            if listener not in self._listeners:
                self._listeners.append(listener)

    def subscribe_tokens(self, security_ids: list[str], exchange: str = "NSE_FNO") -> None:
        new_ids = [sid for sid in security_ids if sid not in self.subscribed_tokens]
        if not new_ids or not self._ws:
            return
        if len(self.subscribed_tokens) + len(new_ids) > DHAN_MAX_TOKENS - 500:
            logger.warning(
                "[DHAN TICKER] approaching %d instrument cap on live connection (have=%d, +%d) — "
                "open positions may stop receiving ticks; consider a 3rd connection if this recurs",
                DHAN_MAX_TOKENS, len(self.subscribed_tokens), len(new_ids),
            )
        self._send_subscribe(new_ids, exchange)
        self.subscribed_tokens.update(new_ids)
        for sid in new_ids:
            self._dynamic_subscriptions[sid] = exchange

    # ── Chain-warming (2nd dedicated connection) ────────────────────────────────

    def _load_prewarm_instruments(self, db) -> list[str]:
        """
        Read admin-configured instruments from algo_subscribe_index collection.
        Returns empty list if admin has not configured anything — no hardcoded fallback.
        """
        try:
            doc = db["algo_subscribe_index"].find_one({"_id": "index_instruments"}) or {}
            instruments = doc.get("instruments")
            if isinstance(instruments, list):
                return [str(i).upper() for i in instruments if str(i).strip()]
        except Exception as exc:
            logger.warning("[DHAN CHAIN FEED] prewarm config load error: %s", exc)
        return []

    # How far ahead of today's trade date an expiry still counts as "current
    # cycle" — the only window admin-configured indices get prewarmed for.
    # 14 days covers this week's expiry + next week's (verified against live
    # SENSEX/NIFTY token counts: 1,906 tokens vs 7,138 for every future
    # expiry the exchange has listed — SENSEX alone runs out to 2031-06-26,
    # strikes that see literally zero trades until they're actually close).
    # Comfortably clears Dhan's 5,000-token single-connection cap with room
    # to spare for stocks/other underlyings, instead of forcing the chain-
    # feed pool to auto-scale into a 2nd connection just for index prewarm.
    PREWARM_CURRENT_CYCLE_DAYS = 14

    def _prewarm_index_chains(self, db, underlyings: list[str]) -> None:
        """
        Subscribe CURRENT-CYCLE expiry chains (see PREWARM_CURRENT_CYCLE_DAYS)
        for admin-configured index instruments (stored in algo_subscribe_index
        collection, default: NIFTY + SENSEX) at ticker startup — same always-on
        pattern as AlgoTest's prices.algotest.in feed, scoped to the contracts
        that actually trade instead of every expiry the exchange has listed.

        Every user's strategy fires against an in-memory ltp_map dict read
        instead of a REST call, regardless of which expiry they chose — a
        strategy on a far expiry outside this window still gets warmed on
        first use (option_leg_prewarm.py / fetch_full_chain's own on-demand
        warm_chain_tokens call), just not pre-subscribed at boot.
        """
        try:
            tok_col = db["active_option_tokens"]
        except Exception as exc:
            logger.warning("[DHAN CHAIN FEED] prewarm: db access error: %s", exc)
            return

        configured = self._load_prewarm_instruments(db)
        if not configured:
            # print("[DHAN CHAIN FEED] prewarm skipped — no instruments configured in algo_subscribe_index")
            return

        today = nse_trade_date()
        cutoff = (datetime.strptime(today, "%Y-%m-%d") + timedelta(days=self.PREWARM_CURRENT_CYCLE_DAYS)).strftime("%Y-%m-%d")
        # Only prewarm instruments present in both admin config and active spot tokens.
        active_set = set(underlyings) if underlyings else set()
        index_underlyings = [u for u in configured if not active_set or u in active_set]
        if not index_underlyings:
            # print(f"[DHAN CHAIN FEED] prewarm skipped — configured={configured} not in active spot tokens={list(active_set)}")
            return

        # print(f"[DHAN CHAIN FEED] prewarm instruments={index_underlyings} cutoff={cutoff}")

        for underlying in index_underlyings:
            try:
                raw_expiries = tok_col.distinct(
                    "expiry",
                    {"broker": "dhan", "instrument": underlying, "expiry": {"$gte": today, "$lte": cutoff}},
                )
                expiries = sorted(str(e)[:10] for e in raw_expiries if e)
                if not expiries:
                    continue

                total_tokens = 0
                for expiry in expiries:
                    try:
                        docs = list(tok_col.find(
                            {"broker": "dhan", "instrument": underlying, "expiry": {"$regex": f"^{expiry}"}},
                            {"token": 1, "tokens": 1, "ws_segment": 1, "_id": 0},
                        ))
                        by_segment: dict[str, list[str]] = {}
                        for d in docs:
                            tok = str(d.get("token") or d.get("tokens") or "").strip()
                            if tok:
                                by_segment.setdefault(str(d.get("ws_segment") or "NSE_FNO"), []).append(tok)
                        for segment, ids in by_segment.items():
                            self.warm_chain_tokens(ids, segment)
                        total_tokens += len(docs)
                    except Exception as exc:
                        logger.warning("[DHAN CHAIN FEED] prewarm error underlying=%s expiry=%s: %s", underlying, expiry, exc)

                if total_tokens:
                    # print(f"[DHAN CHAIN FEED] prewarmed {underlying} expiries={len(expiries)} total_tokens={total_tokens}")
                    pass
            except Exception as exc:
                logger.warning("[DHAN CHAIN FEED] prewarm error underlying=%s: %s", underlying, exc)

    def _prewarm_all_stock_spots(self, db) -> None:
        """
        Subscribe every F&O stock's SPOT (NSE_EQ) token at ticker startup —
        same always-on principle as _prewarm_index_chains, but for spot
        price only, NOT full option chains. Deliberately NOT prewarming
        full stock option chains: ~208 stocks × full chain would be ~96k
        contracts, ~4x Dhan's entire 25,000-token account cap (5 connections
        × 5000) — confirmed by counting active_option_tokens directly.
        Spot-only is ~208 extra tokens on the main connection, negligible
        against that cap. Lets pages like the paper-trade instrument list
        show every stock's live price from ltp_map/spot_map immediately on
        load, with zero REST call and zero rate-gate wait per instrument.
        """
        try:
            stocks = sorted({
                str(u).strip().upper()
                for u in db["active_option_tokens"].distinct(
                    "instrument", {"broker": "dhan", "instrument_type": "stock"},
                )
                if u
            })
        except Exception as exc:
            logger.warning("[DHAN STOCK SPOT PREWARM] instrument list error: %s", exc)
            return
        if not stocks:
            # print("[DHAN STOCK SPOT PREWARM] skipped — no stock instruments found in active_option_tokens")
            return

        try:
            from features.execution_socket import _get_dhan_equity_sec_id
        except Exception as exc:
            logger.warning("[DHAN STOCK SPOT PREWARM] import error: %s", exc)
            return

        subscribed = 0
        for underlying in stocks:
            try:
                if underlying in self._active_spot_tokens.values():
                    continue
                sec_id = _get_dhan_equity_sec_id(underlying)
                if sec_id:
                    self.register_spot_underlying(sec_id, underlying, exchange="NSE_EQ")
                    subscribed += 1
            except Exception as exc:
                logger.warning("[DHAN STOCK SPOT PREWARM] error underlying=%s: %s", underlying, exc)
        # print(f"[DHAN STOCK SPOT PREWARM] subscribed {subscribed}/{len(stocks)} stock spot tokens")

    def warm_chain_tokens(self, security_ids: list[str], exchange: str = "NSE_FNO") -> None:
        """
        Pre-subscribe an entire option chain on the chain-feed connection
        pool so delta/premium entry selection always finds a warm ltp_map
        entry instead of falling through to a REST quote call for strikes
        nobody has an open position in yet. Safe to call on every
        fetch_full_chain() — already-subscribed tokens are filtered out, so
        repeat calls for the same chain are a no-op after the first.

        Auto-scales: if the connection currently holding chain tokens is
        near Dhan's 5000-instrument cap, a NEW connection is opened
        automatically (up to MAX_CHAIN_POOL_SIZE) instead of dropping the
        chain — so a busy day with many distinct underlyings/expiries across
        users keeps warming chains instead of silently falling back to REST.
        """
        new_ids = [str(sid).strip() for sid in security_ids if str(sid or "").strip()]
        new_ids = [sid for sid in new_ids if sid not in self.chain_subscribed_tokens]
        if not new_ids:
            return

        with self._chain_lock:
            idx = self._pick_chain_pool_slot(len(new_ids))
            if idx is None:
                logger.error(
                    "[DHAN CHAIN FEED] all %d chain connections at/near %d-instrument cap — "
                    "dropping warm for this batch (%d tokens); will fall back to REST",
                    len(self._chain_pool), DHAN_MAX_TOKENS, len(new_ids),
                )
                return
            entry = self._chain_pool[idx]
            entry["tokens_by_exchange"].setdefault(exchange, set()).update(new_ids)
            entry["count"] += len(new_ids)

        self.chain_subscribed_tokens.update(new_ids)
        self._ensure_chain_connection_started(idx)
        ws = self._chain_pool[idx].get("ws")
        # print(f"[DHAN CHAIN FEED DEBUG] warm_chain_tokens exchange={exchange} idx={idx} "
              # f"ws_set={ws is not None} new_ids_count={len(new_ids)} sample={new_ids[:3]}")
        if ws:
            self._send_chain_subscribe(ws, new_ids, exchange)
        # else: connection still coming up — _on_open subscribes everything in
        # tokens_by_exchange once connected.

    def _pick_chain_pool_slot(self, incoming_count: int) -> int | None:
        """Find a pool connection with room, or allocate a new one. Caller holds _chain_lock."""
        headroom = DHAN_MAX_TOKENS - 500
        for i, entry in enumerate(self._chain_pool):
            if entry["count"] + incoming_count <= headroom:
                return i
        if len(self._chain_pool) < MAX_CHAIN_POOL_SIZE:
            self._chain_pool.append({"ws": None, "started": False, "tokens_by_exchange": {}, "count": 0})
            new_idx = len(self._chain_pool) - 1
            # print(f"[DHAN CHAIN FEED] opening chain connection #{new_idx + 1} "
                  # f"(pool now {len(self._chain_pool)}/{MAX_CHAIN_POOL_SIZE})")
            return new_idx
        return None

    def _ensure_chain_connection_started(self, idx: int) -> None:
        entry = self._chain_pool[idx]
        if entry["started"]:
            return
        with self._chain_lock:
            if entry["started"]:
                return
            if not self._user_id or not self._access_token:
                logger.warning("[DHAN CHAIN FEED] cannot start #%d — main ticker credentials not set yet", idx + 1)
                return
            entry["started"]    = True
            self._chain_stopped = False
            threading.Thread(
                target=self._run_chain_ws,
                args=(idx,),
                daemon=True,
                name=f"dhan_chain_feed_ws_{idx + 1}",
            ).start()

    def _send_chain_subscribe(self, ws, security_ids: list[str], exchange: str) -> None:
        # Dhan caps subscribe messages at 100 instruments each — same chunking
        # rule as the main connection's _send_subscribe. REQ_FULL_SUB (not
        # REQ_TICKER_SUB) — Dhan's docs cap instrument count identically per
        # connection regardless of mode (5000/connection, no Full-mode
        # penalty), so this trades nothing in capacity for getting OI/bid/ask
        # on the same free WS feed LTP already rides, instead of needing a
        # REST round trip (get_broker_rest_quotes/get_broker_rest_depth) for
        # every chain that isn't already warm.
        for i in range(0, len(security_ids), 100):
            batch = security_ids[i:i + 100]
            msg = json.dumps({
                "RequestCode":     REQ_FULL_SUB,
                "InstrumentCount": len(batch),
                "InstrumentList":  [
                    {"ExchangeSegment": exchange, "SecurityId": sid}
                    for sid in batch
                ],
            })
            try:
                ws.send(msg)
            except Exception as exc:
                logger.warning("[DHAN CHAIN FEED] subscribe send error: %s", exc)

    def _stagger_chain_ws_connect(self) -> None:
        """Block until at least MIN_CHAIN_WS_CONNECT_STAGGER_SECONDS has passed
        since the last chain-feed handshake attempt (first connect or
        reconnect, any pool slot) — see MIN_CHAIN_WS_CONNECT_STAGGER_SECONDS'
        comment for the incident this closes."""
        import time
        with self._chain_ws_connect_lock:
            wait = MIN_CHAIN_WS_CONNECT_STAGGER_SECONDS - (time.time() - self._last_chain_ws_connect_attempt_at)
            if wait > 0:
                time.sleep(wait)
            self._last_chain_ws_connect_attempt_at = time.time()

    def _current_valid_dhan_credentials(self) -> tuple[str, str] | None:
        """Re-reads user_id/access_token fresh from kite_market_config (not
        the copy start() captured, which goes stale the moment a daily
        TOTP refresh — dhan_totp_login.py — writes a new token to Mongo
        without this ticker restarting) and validates it via the same
        profile-API check start() itself uses. Returns None if credentials
        are missing/disabled or the token doesn't actually authenticate —
        callers must treat that as "don't attempt to connect right now",
        not fall back to a stale token."""
        if self._db is None:
            return None
        try:
            cfg = self._db["kite_market_config"].find_one({"broker": "dhan", "enabled": True})
        except Exception as exc:
            logger.warning("[DHAN CHAIN FEED] credential re-fetch failed: %s", exc)
            return None
        if not cfg:
            return None
        user_id = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
        access_token = str(cfg.get("access_token") or "").strip()
        if not user_id or not access_token:
            return None
        if not self._validate_token(access_token)["ok"]:
            return None
        return user_id, access_token

    def _run_chain_ws(self, idx: int) -> None:
        try:
            import websocket
            import ssl
            import time
        except ImportError:
            logger.error("[DHAN CHAIN FEED] websocket-client not installed")
            return

        entry = self._chain_pool[idx]

        def _on_open(ws):
            entry["ws"] = ws
            # print(f"[DHAN CHAIN FEED #{idx + 1}] connected — resubscribing {entry['count']} chain tokens")
            for exch, ids in entry["tokens_by_exchange"].items():
                if ids:
                    self._send_chain_subscribe(ws, list(ids), exch)

        def _on_message(ws, message):
            if self._chain_stopped:
                return
            if isinstance(message, bytes):
                self._handle_chain_binary(message)

        rate_limited = False

        def _on_error(ws, error):
            nonlocal rate_limited
            logger.warning("[DHAN CHAIN FEED #%d] ws error: %s", idx + 1, error)
            if _is_rate_limited_error(error):
                rate_limited = True

        def _on_close(ws, close_status_code, close_msg):
            # print(f"[DHAN CHAIN FEED #{idx + 1}] closed status={close_status_code} msg={close_msg}")
            entry["ws"] = None

        def _on_ping(ws, message):
            try:
                ws.send(message, websocket.ABNF.OPCODE_PONG)
            except Exception:
                pass

        retry_delay = 5
        was_invalid = False
        while not self._chain_stopped:
            # Re-validate against Dhan's own profile API before every attempt — a
            # dropped/failed handshake here almost always means the stored token is
            # stale (main ticker's own start() already gates on this; the chain pool
            # never did, which is what let it hammer Dhan with a known-bad token in
            # a tight reconnect loop — see the module's dhan_totp_login.py refresh
            # flow for how a fresh token actually appears). Skip the WS attempt
            # entirely, and the DB read, when there's nothing valid to try.
            credentials = self._current_valid_dhan_credentials()
            if credentials is None:
                if not was_invalid:
                    logger.warning(
                        "[DHAN CHAIN FEED #%d] no valid Dhan token right now — pausing "
                        "reconnects until kite_market_config has one (rechecking every %.0fs)",
                        idx + 1, INVALID_TOKEN_RECHECK_SECONDS,
                    )
                    was_invalid = True
                time.sleep(INVALID_TOKEN_RECHECK_SECONDS)
                continue
            if was_invalid:
                logger.info("[DHAN CHAIN FEED #%d] valid Dhan token found again — resuming", idx + 1)
                was_invalid = False
                retry_delay = 5
            self._user_id, self._access_token = credentials
            params = urlencode({
                "version":  "2",
                "token":    self._access_token,
                "clientId": self._user_id,
                "authType": "2",
            })
            ws_url = f"{DHAN_WS_BASE}?{params}"

            self._stagger_chain_ws_connect()
            rate_limited = False
            try:
                ws_app = websocket.WebSocketApp(
                    ws_url,
                    on_open=_on_open,
                    on_message=_on_message,
                    on_error=_on_error,
                    on_close=_on_close,
                    on_ping=_on_ping,
                )
                ws_app.run_forever(
                    ping_interval=0,
                    sslopt={"cert_reqs": ssl.CERT_NONE},
                    reconnect=0,
                )
            except Exception as exc:
                logger.error("[DHAN CHAIN FEED #%d] run_forever error: %s", idx + 1, exc)

            if self._chain_stopped:
                break
            entry["ws"] = None
            if rate_limited:
                logger.warning(
                    "[DHAN CHAIN FEED #%d] clientId rate-limited by Dhan — backing off %.0fs",
                    idx + 1, RATE_LIMIT_BACKOFF_SECONDS,
                )
                time.sleep(RATE_LIMIT_BACKOFF_SECONDS)
                retry_delay = 5  # reset the ladder — the long cooldown above already did the waiting
                continue
            # print(f"[DHAN CHAIN FEED #{idx + 1}] disconnected — reconnecting in {retry_delay}s...")
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)

        # print(f"[DHAN CHAIN FEED #{idx + 1}] loop exited")

    def _handle_chain_binary(self, data: bytes) -> None:
        """
        Binary parse for the chain-feed connection. Handles RESP_FULL packets
        (LTP + OI + depth — _send_chain_subscribe now requests REQ_FULL_SUB,
        not REQ_TICKER_SUB; see the option-chain latency investigation this
        completes: bid/ask/OI used to be REST-only for every chain token,
        this puts them on the same free WS feed LTP already used) plus
        RESP_PREV_CLOSE, writing straight into the shared ltp_map/oi_map/
        bid_map/ask_map/prev_close_map. No dispatch_tick, no listener
        notification — chain-warming ticks never touch the execution-critical
        path, same as before this change; only the packet richness grew.
        """
        now_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        _EXCH_NSE_FNO = 2
        _EXCH_BSE_FNO = 3

        offset = 0
        while offset + _HDR.size <= len(data):
            try:
                feed_code, msg_len, exch_seg, security_id = _HDR.unpack_from(data, offset)
            except struct.error:
                break
            pkt_size = _HDR.size + max(0, msg_len)
            if pkt_size < _HDR.size:
                pkt_size = _HDR.size
            offset += pkt_size

            if feed_code not in (RESP_TICKER, RESP_FULL, RESP_PREV_CLOSE):
                continue

            ltp_offset = offset - pkt_size + _HDR.size
            if ltp_offset + 4 > len(data):
                continue
            try:
                ltp_val = _TICKER_LTP.unpack_from(data, ltp_offset)[0]
            except struct.error:
                continue
            if not (ltp_val > 0):
                continue

            sid_str = str(security_id)

            if feed_code == RESP_PREV_CLOSE:
                self.prev_close_map[sid_str] = ltp_val
                continue

            self.ltp_map[sid_str]    = ltp_val
            self.ltp_ts_map[sid_str] = now_ts
            if exch_seg == _EXCH_NSE_FNO:
                self.ltp_map["NSE_" + sid_str] = ltp_val
            elif exch_seg == _EXCH_BSE_FNO:
                self.ltp_map["BSE_" + sid_str] = ltp_val

            if feed_code != RESP_FULL:
                continue

            # OI at offset 34 (ltp_offset+26) — same layout as the main
            # connection's _handle_binary.
            oi_offset = ltp_offset + 26
            if oi_offset + 4 <= len(data):
                try:
                    oi_val = _FULL_OI.unpack_from(data, oi_offset)[0]
                    if oi_val > 0:
                        self.oi_map[sid_str] = oi_val
                except Exception:
                    pass

            # Market depth level 0 (best bid/ask) at offset 62 (ltp_offset+54)
            # — see _FULL_DEPTH_L0's docstring for the verified byte layout.
            depth_offset = ltp_offset + 54
            if depth_offset + _FULL_DEPTH_L0.size <= len(data):
                try:
                    _bid_qty, _ask_qty, _bid_ord, _ask_ord, bid_val, ask_val = \
                        _FULL_DEPTH_L0.unpack_from(data, depth_offset)
                    if bid_val > 0:
                        self.bid_map[sid_str] = bid_val
                        self.bid_qty_map[sid_str] = _bid_qty
                    if ask_val > 0:
                        self.ask_map[sid_str] = ask_val
                        self.ask_qty_map[sid_str] = _ask_qty
                except Exception:
                    pass

    # ── internal ──────────────────────────────────────────────────────────────

    def _send_subscribe(self, security_ids: list[str], exchange: str = "NSE_FNO", request_code: int = REQ_FULL_SUB) -> None:
        if not self._ws:
            return
        # Max 100 per message
        for i in range(0, len(security_ids), 100):
            batch = security_ids[i:i + 100]
            msg = json.dumps({
                "RequestCode":     request_code,
                "InstrumentCount": len(batch),
                "InstrumentList":  [
                    {"ExchangeSegment": exchange, "SecurityId": sid}
                    for sid in batch
                ],
            })
            try:
                self._ws.send(msg)
            except Exception as exc:
                logger.warning("[DHAN TICKER] subscribe send error: %s", exc)

    def _run_ws(
        self,
        user_id: str,
        access_token: str,
        active_spot_tokens: dict[str, str],
        active_vix_token: str,
        nse_option_ids: list[str],
        bse_option_ids: list[str],
    ) -> None:
        try:
            import websocket
            import ssl
            import time
        except ImportError:
            self.status    = "error"
            self.error_msg = "websocket-client not installed — pip install websocket-client"
            logger.error("[DHAN TICKER] %s", self.error_msg)
            return

        params = urlencode({
            "version":  "2",
            "token":    access_token,
            "clientId": user_id,
            "authType": "2",
        })
        ws_url = f"{DHAN_WS_BASE}?{params}"

        def _subscribe_all(ws):
            spot_ids = list(active_spot_tokens.keys()) + [active_vix_token]
            spot_msg = json.dumps({
                "RequestCode":     REQ_TICKER_SUB,
                "InstrumentCount": len(spot_ids),
                "InstrumentList":  [
                    {"ExchangeSegment": DHAN_SPOT_EXCHANGE, "SecurityId": sid}
                    for sid in spot_ids
                ],
            })
            ws.send(spot_msg)
            # print(f"[DHAN TICKER] subscribed {len(spot_ids)} spot+vix indices from DB")

            if nse_option_ids:
                self._send_subscribe(nse_option_ids, "NSE_FNO")
                # print(f"[DHAN TICKER] subscribed {len(nse_option_ids)} NSE_FNO option tokens")
            if bse_option_ids:
                self._send_subscribe(bse_option_ids, "BSE_FNO")
                # print(f"[DHAN TICKER] subscribed {len(bse_option_ids)} BSE_FNO option tokens (SENSEX/BANKEX)")

        def _on_open(ws):
            self._ws    = ws
            self.status = "running"
            # print(f"[DHAN TICKER] connected user_id={user_id}")
            _subscribe_all(ws)

            # Replay every dynamically subscribed token (option legs, stock
            # spot underlyings) to the NEW connection. subscribed_tokens is
            # never cleared across a reconnect, so subscribe_tokens()'s own
            # dedup would otherwise silently skip resending these — see
            # _dynamic_subscriptions' docstring in __init__.
            if self._dynamic_subscriptions:
                by_exchange: dict[str, list[str]] = {}
                for sid, exch in self._dynamic_subscriptions.items():
                    by_exchange.setdefault(exch, []).append(sid)
                for exch, ids in by_exchange.items():
                    self._send_subscribe(ids, exch)
                # print(f"[DHAN TICKER] resubscribed {len(self._dynamic_subscriptions)} "
                      # f"dynamic tokens after reconnect")
            try:
                from features.live_event import sync_live_open_position_subscriptions
                from features.fast_forward_event import sync_fast_forward_open_position_subscriptions
                trade_date = nse_trade_date()
                sync_live_open_position_subscriptions(trade_date)
                sync_fast_forward_open_position_subscriptions(trade_date)
            except Exception as exc:
                logger.warning("[DHAN TICKER] open position sync error: %s", exc)

        def _on_message(ws, message):
            if self._stopped:
                return
            if isinstance(message, bytes):
                self._handle_binary(message)
            elif isinstance(message, str):
                try:
                    data = json.loads(message)
                    # print(f"[DHAN TICKER] text msg: {data}")
                except Exception:
                    pass

        def _on_error(ws, error):
            self.error_msg = str(error)
            logger.error("[DHAN TICKER] ws error: %s", error)
            if _is_rate_limited_error(error):
                self._rate_limited = True

        def _on_close(ws, close_status_code, close_msg):
            # print(f"[DHAN TICKER] closed status={close_status_code} msg={close_msg}")
            if not self._stopped:
                self.status = "reconnecting"

        def _on_ping(ws, message):
            # Explicitly respond to server ping with pong
            try:
                ws.send(message, websocket.ABNF.OPCODE_PONG)
            except Exception:
                pass

        # ── Auto-reconnect loop ────────────────────────────────────────────
        retry_delay = 5
        while not self._stopped:
            self._rate_limited = False
            try:
                ws_app = websocket.WebSocketApp(
                    ws_url,
                    on_open=_on_open,
                    on_message=_on_message,
                    on_error=_on_error,
                    on_close=_on_close,
                    on_ping=_on_ping,
                )
                ws_app.run_forever(
                    ping_interval=0,           # disable client-side pings; Dhan server pings us
                    sslopt={"cert_reqs": ssl.CERT_NONE},
                    reconnect=0,               # we handle reconnect ourselves
                )
            except Exception as exc:
                logger.error("[DHAN TICKER] run_forever error: %s", exc)

            if self._stopped:
                break

            self.status = "reconnecting"
            if self._rate_limited:
                logger.warning(
                    "[DHAN TICKER] clientId rate-limited by Dhan — backing off %.0fs",
                    RATE_LIMIT_BACKOFF_SECONDS,
                )
                time.sleep(RATE_LIMIT_BACKOFF_SECONDS)
                retry_delay = 5  # reset the ladder — the long cooldown above already did the waiting
                continue
            # print(f"[DHAN TICKER] disconnected — reconnecting in {retry_delay}s...")
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)   # exponential backoff, max 60s

        self.status = "stopped"
        # print("[DHAN TICKER] loop exited")

    def _handle_binary(self, data: bytes) -> None:
        """
        Parse Dhan binary feed packets (LITTLE ENDIAN).

        Header (8 bytes):
          byte 0   : feed_response_code (uint8)
          bytes 1-2: message_length     (int16, LE)
          byte 3   : exchange_segment   (int8)
          bytes 4-7: security_id        (int32, LE)

        Ticker payload (ResponseCode=2, bytes 8-15):
          bytes 8-11 : LTP              (float32, LE)
          bytes 12-15: last_trade_time  (int32, LE)
        """
        # Explicit UTC instant + explicitly-derived IST trade_date — not the
        # process's own system clock (production is UTC; a local dev box may
        # be IST — naked datetime.now() would silently differ between the
        # two). Mirrors kite_ticker.py's already-fixed _on_ticks exactly;
        # this is the Dhan-WS counterpart of that same tick-handler fix.
        now_dt      = datetime.now(timezone.utc).replace(tzinfo=None)
        now_ts      = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        trade_date  = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
        now_minute  = now_ts[:16]
        listen_time = now_ts[11:16]

        spot_ticks_received: list[tuple[str, float, str]] = []
        changed: dict[str, float] = {}
        # Only ever populated for RESP_FULL packets (F&O option legs, main connection) —
        # see the depth-parsing block below. Relayed to internal-tick listeners the same
        # way `changed` (LTP) is, so MPP pricing can read live bid/ask instead of a stale
        # REST-cached value.
        changed_bid: dict[str, float] = {}
        changed_ask: dict[str, float] = {}
        # Quantity alongside price — bid_val/ask_val alone tell a central-tick client
        # (no direct WS of its own) what price is available, but not how much size is
        # behind it, which _walk_depth_for_qty (live_order_manager.py) needs to know
        # whether that price actually covers an order's full quantity. Without this,
        # any consumer of the price-only relay has to treat every fast-path quote as
        # "unknown coverage" (see dhan_broker.py's DhanAdapter.quote()).
        changed_bid_qty: dict[str, int] = {}
        changed_ask_qty: dict[str, int] = {}

        _fno_count_in_msg = 0
        _idx_count_in_msg = 0
        _full_count_in_msg = 0

        # Exchange segment constants (from Dhan binary protocol)
        # 0 = IDX_I (indices), 2 = NSE_FNO, 3 = BSE_FNO
        _EXCH_IDX     = 0
        _EXCH_NSE_FNO = 2
        _EXCH_BSE_FNO = 3

        offset = 0
        while offset + _HDR.size <= len(data):
            try:
                feed_code, msg_len, _exch_seg, security_id = _HDR.unpack_from(data, offset)
            except struct.error:
                break

            # Advance by packet size (header + payload)
            pkt_size = _HDR.size + max(0, msg_len)
            if pkt_size < _HDR.size:
                pkt_size = _HDR.size
            offset += pkt_size

            if feed_code == RESP_DISCONNECT:
                # print("[DHAN TICKER] feed disconnect packet received")
                continue

            # ── OI Data Packet (Code 5) — sent by Dhan alongside subscriptions ──
            # Header + int32 OI at offset 8. No LTP in this packet.
            if feed_code == RESP_OI:
                pkt_base = offset - pkt_size
                oi_byte = pkt_base + _HDR.size
                if oi_byte + 4 <= len(data):
                    try:
                        oi_val = _OI_PKT.unpack_from(data, oi_byte)[0]
                        if oi_val > 0:
                            self.oi_map[str(security_id)] = oi_val
                    except Exception:
                        pass
                continue

            if feed_code not in (RESP_TICKER, RESP_QUOTE, RESP_FULL, RESP_PREV_CLOSE):
                continue

            # Count by exchange segment and feed type for diagnostics
            if _exch_seg == _EXCH_IDX:
                _idx_count_in_msg += 1
            elif _exch_seg == _EXCH_NSE_FNO:
                _fno_count_in_msg += 1
            if feed_code == RESP_FULL:
                _full_count_in_msg += 1

            # LTP is at bytes 8-11 (first 4 bytes after header)
            ltp_offset = offset - pkt_size + _HDR.size
            if ltp_offset + 4 > len(data):
                continue

            try:
                ltp_val = _TICKER_LTP.unpack_from(data, ltp_offset)[0]
            except struct.error:
                continue

            if not (ltp_val > 0):
                continue

            sid_str = str(security_id)

            # Previous Day Data packet (code 6) — first float is yesterday's
            # closing price, not a live tick. Keep it in its own map so
            # change_pct/change_points can read a genuine prior-close without
            # a Mongo lookup; must not land in ltp_map (that's "current price").
            if feed_code == RESP_PREV_CLOSE:
                self.prev_close_map[sid_str] = ltp_val
                continue

            self.ltp_map[sid_str]    = ltp_val
            self.ltp_ts_map[sid_str] = now_ts
            changed[sid_str]         = ltp_val

            # Also store exchange-prefixed key ("NSE_54808", "BSE_12345") so code
            # that stores tokens with the exchange prefix can still find the LTP.
            if _exch_seg == _EXCH_NSE_FNO:
                _pfx = "NSE_" + sid_str
                self.ltp_map[_pfx] = ltp_val
                changed[_pfx]      = ltp_val
            elif _exch_seg == _EXCH_BSE_FNO:
                _pfx = "BSE_" + sid_str
                self.ltp_map[_pfx] = ltp_val
                changed[_pfx]      = ltp_val

            # Ticker: last_trade_time at ltp_offset+4 (int32)
            ltt_offset = ltp_offset + 4
            if feed_code == RESP_TICKER and ltt_offset + 4 <= len(data):
                try:
                    ltt_val = _TICKER_LTT.unpack_from(data, ltt_offset)[0]
                    if ltt_val > 0:
                        self.ltp_trade_ts_map[sid_str] = ltt_val
                except struct.error:
                    pass

            # Full packet: OI at offset 34 (ltp_offset+26), int32
            # Layout: LTP(4) + LTQ(2) + LTT(4) + ATP(4) + Vol(4) + Sell(4) + Buy(4) + OI(4)
            #         = 4+2+4+4+4+4+4 = 26 bytes before OI
            if feed_code == RESP_FULL:
                oi_offset = ltp_offset + 26
                if oi_offset + 4 <= len(data):
                    try:
                        oi_val = _FULL_OI.unpack_from(data, oi_offset)[0]
                        if oi_val > 0:
                            self.oi_map[sid_str] = oi_val
                    except Exception:
                        pass

                # Market depth level 0 (best bid/ask) at offset 62 (ltp_offset+54) — see
                # _FULL_DEPTH_L0's docstring for the verified byte layout. Only ever present
                # on RESP_FULL — both the main connection (F&O option legs) and the
                # chain-feed pool (_handle_chain_binary mirrors this same parse) now
                # subscribe REQ_FULL_SUB. Feeds _resolve_mpp_price's bid/ask directly
                # instead of it falling back to a stale REST-cached value.
                depth_offset = ltp_offset + 54
                if depth_offset + _FULL_DEPTH_L0.size <= len(data):
                    try:
                        _bid_qty, _ask_qty, _bid_ord, _ask_ord, bid_val, ask_val = \
                            _FULL_DEPTH_L0.unpack_from(data, depth_offset)
                        if bid_val > 0:
                            self.bid_map[sid_str] = bid_val
                            self.bid_qty_map[sid_str] = _bid_qty
                            changed_bid[sid_str] = bid_val
                            changed_bid_qty[sid_str] = _bid_qty
                        if ask_val > 0:
                            self.ask_map[sid_str] = ask_val
                            self.ask_qty_map[sid_str] = _ask_qty
                            changed_ask[sid_str] = ask_val
                            changed_ask_qty[sid_str] = _ask_qty
                    except Exception:
                        pass

            if sid_str in self._active_spot_tokens:
                underlying = self._active_spot_tokens[sid_str]
                self.spot_map[underlying] = ltp_val
                spot_ticks_received.append((underlying, ltp_val, now_ts))

        # Log segment + feed-type breakdown to file
        if self.tick_count < 100:
            logger.info('[DHAN BINARY SEG] tick_count=%d idx=%d fno=%d full=%d changed=%d oi_map=%d',
                        self.tick_count, _idx_count_in_msg, _fno_count_in_msg,
                        _full_count_in_msg, len(changed), len(self.oi_map))

        if not changed:
            return

        self.tick_count += len(changed)

        if self.tick_count <= len(changed):
            logger.info('[DHAN FIRST TICKS] count=%d spot_map=%s sample=%s oi_map=%d',
                        len(changed), dict(self.spot_map),
                        list(changed.items())[:5], len(self.oi_map))

        try:
            live_tick_dispatcher.dispatch_tick(
                scope="nse",
                trade_date=trade_date,
                now_ts=now_ts,
                now_minute=now_minute,
                listen_time=listen_time,
                broker_ltp_map=dict(changed),
                spot_ticks_received=spot_ticks_received,
            )
        except Exception as exc:
            logger.error("[DHAN TICKER] dispatch error: %s", exc)

        listeners = list(self._listeners)
        if listeners:
            payload = {
                "timestamp":       now_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
                # Full ltp_map deliberately omitted — no listener reads it (only
                # changed_ltp_map/spot_map below), and copying the whole map on every
                # tick was pure waste that got worse the more tokens were subscribed.
                "spot_map":        dict(self.spot_map),
                "changed_ltp_map": changed,
                # New, additive keys — a listener that only reads changed_ltp_map (existing
                # behavior) is completely unaffected. Lets a central-tick relay (ws_main.py's
                # _InternalTickHub) forward OI/bid/ask too, instead of only LTP.
                "changed_oi_map":  {sid: self.oi_map[sid] for sid in changed if sid in self.oi_map},
                "changed_bid_map": changed_bid,
                "changed_ask_map": changed_ask,
                "changed_bid_qty_map": changed_bid_qty,
                "changed_ask_qty_map": changed_ask_qty,
                "tick_count":      self.tick_count,
                "status":          self.status,
            }
            for listener in listeners:
                try:
                    listener(payload)
                except Exception as exc:
                    logger.warning("[DHAN TICKER] listener error: %s", exc)


dhan_ticker_manager = _DhanTickerManager()
