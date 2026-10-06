"""
delta_exchange_ws.py
──────────────────────
Delta Exchange's own public websocket (wss://socket.india.delta.exchange,
channel "v2/ticker") — completely separate connection from the existing
Dhan/Kite ticker (features/dhan_ticker.py) and from algo.websocket's
/ws/internal-ticks hub. Delta is a different exchange with its own symbol
set (BTC/ETH crypto options, not NSE F&O), so it gets its own connection,
its own subscription set, and its own in-memory cache — nothing here touches
features/broker_gateway.py or its ticker_manager.

No auth needed: v2/ticker is a public channel.

Auto-started: simulator_main.py's _auto_start_delta_ticker startup hook
pre-subscribes both supported underlyings (BTC, ETH) in a background thread
at process boot, so this connection — and this process's own server-side
connection specifically, never a browser connecting to Delta directly, see
delta_live_quote_socket.py — is warm before the first real request arrives
instead of cold-starting on it. ensure_subscribed() itself stays idempotent/
cheap to call again per-request (delta_exchange_router.py still calls it on
every chain request, same as before), so this is purely additive — nothing
about the lazy-safe design changed, there's just also a startup nudge now.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone

import websocket

from features.delta_exchange_client import build_chain_from_tickers, list_expiries

log = logging.getLogger(__name__)

WS_URL = "wss://socket.india.delta.exchange"
_STALE_AFTER_SECONDS = 8.0   # snapshot older than this is treated as cold — caller falls back to REST
_RECONNECT_DELAY_SECONDS = 3.0


class _DeltaTickerManager:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ws_app: websocket.WebSocketApp | None = None
        self._thread: threading.Thread | None = None
        self._started = False
        self._connected = False
        self._stop_requested = False

        # symbol -> latest raw ticker dict
        self._ticker_cache: dict[str, dict] = {}
        self._ticker_seen_at: dict[str, float] = {}

        # Set on every tick (see _on_message) — lets a poller (e.g.
        # delta_alert_checker.py) wait for the next real tick instead of a
        # fixed sleep, the same tick-driven pattern
        # broker_add_tick_listener/CentralTickClient gives the NSE side.
        # Deliberately a plain Event, not a listener-list API: this class has
        # no subscriber registry today and this is the only current consumer.
        self.tick_event = threading.Event()

        # (underlying, resolved_expiry) -> symbols subscribed for that pair. Keyed per-expiry
        # (not just per-underlying) so multiple expiries of the same underlying can be watched
        # concurrently without each new ensure_subscribed() call for a different expiry
        # clobbering the previous one's entry — CryptoTradeNew.tsx's live-chain hook routinely
        # wants several at once now (main table + payoff-chart overlay + Add/Edit picker +
        # prewarm, see useLiveChainSocketMulti), and a single dict slot per underlying meant
        # only the MOST RECENTLY resolved expiry's snapshot was ever servable — every other
        # concurrently-watched expiry's get_chain_snapshot() call permanently missed (wrong
        # "expiry" on the shared slot) and fell back to REST, while ensure_subscribed() kept
        # re-overwriting that one shared slot back and forth between whichever expiries were
        # being polled that tick. Grows as new (underlying, expiry) pairs are requested; never
        # shrinks — option chains are cheap to keep warm.
        self._subscriptions: dict[tuple[str, str], set[str]] = {}

        # underlying -> (resolved_at, expiries) — ensure_subscribed() is
        # called on every poll from the router (every few seconds per open
        # browser tab); without this, "nearest expiry" resolution would hit
        # Delta's REST /v2/products on every single poll just to confirm
        # nothing changed. Expiries only ever change once a day (contracts
        # expiring), so a wide TTL is safe.
        self._expiry_cache: dict[str, tuple[float, list[str]]] = {}
        _EXPIRY_CACHE_TTL = 30.0
        self._EXPIRY_CACHE_TTL = _EXPIRY_CACHE_TTL

    # ── connection lifecycle ────────────────────────────────────────────────

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._started = True
            self._stop_requested = False
            self._thread = threading.Thread(target=self._run_forever, daemon=True, name="delta_ws")
            self._thread.start()
            log.info("[DeltaWS] connection thread started")

    def stop(self) -> None:
        """Close the connection and stop the reconnect loop — added for the
        admin Monitors page's Crypto Live Monitor Stop button, which
        previously had no way to fully disconnect this (start() was
        idempotent-only, no stop path existed before)."""
        with self._lock:
            if not self._started:
                return
            self._started = False
            self._stop_requested = True
            ws_app = self._ws_app
            thread = self._thread
        if ws_app is not None:
            try:
                ws_app.close()
            except Exception:
                log.debug("[DeltaWS] error closing ws_app during stop", exc_info=True)
        self._connected = False
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        with self._lock:
            self._thread = None
        log.info("[DeltaWS] stopped")

    def _run_forever(self) -> None:
        while not self._stop_requested:
            try:
                self._ws_app = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                self._ws_app.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                log.exception("[DeltaWS] run_forever error")
            self._connected = False
            if self._stop_requested:
                break
            time.sleep(_RECONNECT_DELAY_SECONDS)

    def _on_open(self, ws) -> None:
        self._connected = True
        log.info("[DeltaWS] connected")
        # Re-send every subscription accumulated so far (covers reconnects).
        with self._lock:
            all_symbols = sorted({s for symbols in self._subscriptions.values() for s in symbols})
        if all_symbols:
            self._send_subscribe(all_symbols)

    def _on_message(self, ws, message: str) -> None:
        try:
            data = json.loads(message)
        except Exception:
            return
        if data.get("type") != "v2/ticker":
            return
        symbol = data.get("symbol")
        if not symbol:
            return
        now = time.monotonic()
        with self._lock:
            self._ticker_cache[symbol] = data
            self._ticker_seen_at[symbol] = now
        self.tick_event.set()
        self._dispatch_to_live_pipeline(symbol, data)
        self._dispatch_to_alert_engine(symbol, data)

    def _dispatch_to_live_pipeline(self, symbol: str, data: dict) -> None:
        """
        Feeds this tick into live_tick_dispatcher — the same entry point
        dhan_ticker.py/kite_ticker.py call on every NSE tick — so live/
        fast-forward/forward-test crypto trades get momentum-entry checks
        (execution_socket._process_momentum_pending_feature_legs, see
        live_tick_dispatcher._process_one_trade_momentum's Delta branch) and
        SL/Target exit checks (kite_event.broker_live_tick, already broker-
        agnostic) driven by Delta's own tick stream. Without this, that
        processing would only ever run when a Dhan/Kite tick happens to
        arrive — i.e. only during NSE market hours, completely missing
        crypto's actual 24/7 trading window this WS runs in.

        Best-effort: any failure here must never break tick caching above
        (already committed by the time this runs) or crash the WS receive
        loop — same isolation dhan_ticker.py's own dispatch_tick call has.
        """
        try:
            from features.delta_exchange_client import DELTA_CONTRACT_VALUE, _parse_option_symbol
            from features.live_tick_dispatcher import live_tick_dispatcher

            parsed = _parse_option_symbol(symbol)
            is_perpetual = not parsed and symbol.endswith("USD")
            underlying = str(parsed.get("underlying") or "").strip().upper()
            if not underlying and is_perpetual:
                underlying = symbol[:-3]
            if not underlying:
                return
            # Perpetual mark_price is already the real spot-equivalent USD price — do
            # NOT apply DELTA_CONTRACT_VALUE scaling to it (that only converts an
            # OPTION's per-1-underlying-unit quote to its real per-contract price; see
            # delta_exchange_client.py's own comment: "Perpetual futures are NOT
            # included... contract_value there only affects margin/notional sizing,
            # not the quote itself"). Applying it here would have silently deflated
            # every spot tick by 1000x for BTC.
            contract_value = 1.0 if is_perpetual else DELTA_CONTRACT_VALUE.get(underlying, 1.0)
            ltp = float(data.get("mark_price") or 0) * contract_value
            if ltp <= 0:
                return

            # Crypto trades 24/7 with no NSE-style session boundary, so unlike
            # kite_ticker.py's NSE tick handler there's no separate IST-vs-UTC
            # split needed here — trade_date and the entry/exit gate both use
            # the same true-UTC "now" (explicit timezone.utc, independent of
            # whatever timezone this process's OS clock happens to be set to).
            now_dt = datetime.now(timezone.utc).replace(tzinfo=None)
            now_ts = now_dt.strftime("%Y-%m-%dT%H:%M:%S")
            live_tick_dispatcher.dispatch_tick(
                scope="crypto",
                trade_date=now_ts[:10],
                now_ts=now_ts,
                now_minute=now_ts[:16],
                listen_time=now_ts[11:16],
                broker_ltp_map={symbol: ltp},
                spot_ticks_received=[(underlying, ltp, now_ts)] if is_perpetual else [],
            )
        except Exception:
            log.debug("[DeltaWS] live-pipeline dispatch failed symbol=%s", symbol, exc_info=True)

    def _dispatch_to_alert_engine(self, symbol: str, data: dict) -> None:
        """Feeds this tick into the crypto signal/alert engine's token-routed
        hot path (simulator/delta_alert_checker.py's on_underlying_tick) —
        the "Market WebSocket Tick -> Token Router" entry point from the
        low-CPU signal-engine design: this call only ever evaluates the ONE
        underlying that just ticked, never every crypto alert in the system.

        Only the {UNDERLYING}USD spot-index ticker carries spot_price — the
        same price delta_alert_checker.py's alerts are evaluated against
        (see that module's own run_cycle) — so this is a no-op for every
        individual option-contract ticker symbol.

        Best-effort/isolated for the same reason _dispatch_to_live_pipeline
        above is: must never break tick caching (already committed by the
        time this runs) or crash the WS receive loop."""
        try:
            if not symbol.endswith("USD"):
                return
            underlying = symbol[:-3]
            spot = data.get("spot_price")
            if not spot:
                return
            spot = float(spot)
            if spot <= 0:
                return

            from simulator.delta_alert_checker import CRYPTO_UNDERLYINGS, on_underlying_tick

            if underlying not in CRYPTO_UNDERLYINGS:
                return
            on_underlying_tick(underlying, spot, time.time() * 1000)
        except Exception:
            log.debug("[DeltaWS] alert-engine dispatch failed symbol=%s", symbol, exc_info=True)

    def _on_error(self, ws, error) -> None:
        log.warning("[DeltaWS] error: %s", error)

    def _on_close(self, ws, code, msg) -> None:
        self._connected = False
        log.info("[DeltaWS] closed code=%s msg=%s", code, msg)

    def _send_subscribe(self, symbols: list[str]) -> None:
        if not self._ws_app or not self._connected:
            return
        try:
            self._ws_app.send(json.dumps({
                "type": "subscribe",
                "payload": {"channels": [{"name": "v2/ticker", "symbols": symbols}]},
            }))
        except Exception:
            log.warning("[DeltaWS] subscribe send failed for %s", symbols)

    # ── subscription management ─────────────────────────────────────────────

    def ensure_subscribed(self, underlying: str, expiry: str = "") -> str:
        """Starts the connection if needed, resolves the nearest expiry if
        none given, and subscribes to that expiry's option symbols plus the
        underlying's perpetual (for spot) — additively, alongside whichever
        other expiries of this same underlying are already being watched (see
        _subscriptions' own comment). Returns the resolved expiry. Cheap to
        call on every request — no-ops once this exact (underlying, expiry)
        pair is already subscribed."""
        self.start()

        expiries = self._get_expiries_cached(underlying)
        if not expiries:
            return expiry
        # A concrete (non-nearest) expiry that's no longer in Delta's own live list has
        # since expired — without this check, a caller that had this exact expiry cached
        # in _subscriptions from before it expired hits the "already subscribed" early
        # return below FOREVER (_subscriptions never shrinks/re-validates on its own, see
        # its own comment), permanently serving that dead expiry's now-stale/empty
        # snapshot instead of ever rolling over. This is what actually produced a
        # requested_expiry equal to yesterday's date with an empty CE/PE chain — the
        # frontend's picker/overlay/prewarm subscription had locked onto that date and
        # kept getting served straight out of this cache-hit branch, well past its real
        # expiry. Falling back to nearest here (same as "" would resolve to) self-heals
        # it, same as a fresh instrument switch already does client-side.
        if expiry and expiry not in expiries:
            expiry = ""
        resolved_expiry = expiry or expiries[0]
        key = (underlying, resolved_expiry)
        if key in self._subscriptions:
            return resolved_expiry

        from features.delta_exchange_client import list_products
        products = list_products(underlying)
        suffix = resolved_expiry[0:2] + resolved_expiry[3:5] + resolved_expiry[8:10]
        symbols = [p["symbol"] for p in products if p.get("symbol", "").endswith(suffix)]
        symbols.append(f"{underlying}USD")  # perpetual, for a live spot tick

        with self._lock:
            self._subscriptions[key] = set(symbols)
        self._send_subscribe(symbols)
        return resolved_expiry

    def _get_expiries_cached(self, underlying: str) -> list[str]:
        now = time.monotonic()
        cached = self._expiry_cache.get(underlying)
        if cached and (now - cached[0]) < self._EXPIRY_CACHE_TTL:
            return cached[1]
        expiries = list_expiries(underlying)
        if expiries:
            self._expiry_cache[underlying] = (now, expiries)
            return expiries
        return cached[1] if cached else []

    def get_expiries(self, underlying: str) -> list[str]:
        """Public wrapper the router uses to fill the 'expiries' field —
        shares the same 30s cache ensure_subscribed() uses internally."""
        return self._get_expiries_cached(underlying)

    # ── reads ────────────────────────────────────────────────────────────────

    def get_chain_snapshot(self, underlying: str, expiry: str, *, min_fresh_ratio: float = 0.5) -> dict | None:
        """
        Returns a chain built from cached WS ticks — BEST-EFFORT, not
        all-or-nothing. Originally this required a fresh tick for EVERY
        subscribed symbol before returning anything at all; on a chain with
        40-80 strikes, one illiquid far-OTM strike going >8s without a tick
        (routine for low-interest strikes) silently forced a REST fallback
        for the WHOLE chain — including the near-ATM strikes an entry
        actually needed, which already had fresh ticks. That REST round
        trip (fetch_option_chain_rest) was re-adding multi-second latency
        at entry time even after crypto_leg_prewarm.py warmed the
        subscription — this was the remaining piece of the "why isn't
        entry <1s" gap.

        Now: build the chain from whatever IS fresh, dropping only the
        stale/missing symbols. Only returns None if fewer than
        min_fresh_ratio of the subscribed symbols have a fresh tick — a
        genuinely cold/just-subscribed chain still correctly falls back to
        REST, but one quiet strike among dozens of active ones no longer
        does. Strike selection (select_strike_live) only ever needs the
        strikes near spot/ATM to resolve an ATM/OTMn/ITMn entry_kind — those
        are exactly the ones ticking most often, so they're the least
        likely to ever be the missing ones.
        """
        symbols = self._subscriptions.get((underlying, expiry))
        if not symbols:
            return None

        now = time.monotonic()
        with self._lock:
            tickers = []
            fresh_count = 0
            for symbol in symbols:
                seen_at = self._ticker_seen_at.get(symbol)
                if seen_at is None or (now - seen_at) > _STALE_AFTER_SECONDS:
                    continue
                fresh_count += 1
                tickers.append(self._ticker_cache[symbol])

        fresh_ratio = fresh_count / len(symbols) if symbols else 0.0
        if not tickers or fresh_ratio < min_fresh_ratio:
            return None

        payload = build_chain_from_tickers(underlying, expiry, tickers)
        payload["expiries"] = []  # filled in by the router from a cheap cached list, not re-fetched here
        payload["source"] = "ws"
        payload["fresh_ratio"] = fresh_ratio
        return payload

    def get_ticker(self, symbol: str) -> dict | None:
        """Single-symbol read of the live cache — unlike get_chain_snapshot
        above, this doesn't require the whole chain to be fresh, just this
        one symbol. Used by delta_live_quote_socket.py, which pushes
        individual (possibly cross-expiry) legs/perpetuals a browser session
        subscribed to, not a whole chain snapshot. Thread-safe (same lock
        _on_message writes under)."""
        with self._lock:
            return self._ticker_cache.get(symbol)

    def get_ltp_map(self, underlying: str) -> dict[str, float]:
        """
        {symbol: raw points ltp} for every symbol currently subscribed under
        this underlying, across all its subscribed expiries — the momentum-
        pending entry pipeline (execution_socket._process_momentum_
        pending_feature_legs, via live_tick_dispatcher._run_momentum_for_live_ff)
        needs to check a leg's price against a target every tick regardless of
        which expiry it belongs to, the same role broker_ticker_manager.ltp_map
        plays for NSE trades — this is that map's Delta equivalent. Raw points
        (Delta's own quoted mark_price, unscaled) — matches entry_trade.price's
        convention (see delta_event._get_delta_ltp's matching comment). A
        caller that needs a real $ figure must apply DELTA_CONTRACT_VALUE itself.
        """
        symbols: set[str] = set()
        with self._lock:
            for (sub_underlying, _expiry), subscribed_symbols in self._subscriptions.items():
                if sub_underlying == underlying:
                    symbols.update(subscribed_symbols)
            return {
                sym: float(self._ticker_cache[sym].get('mark_price') or 0)
                for sym in symbols
                if sym in self._ticker_cache
            }

    def get_status(self) -> dict:
        """The actual "is the crypto socket connected" answer — everything
        else crypto-side (chart live ticks, delta_alert_checker.py, the
        option chain) reads through this same in-process cache, so this one
        upstream connection being down silently stales all of them at once.
        Exposed via delta_exchange_router.py's /ws-status for the admin
        Monitors page (see delta_exchange_router.py's own comment on why
        this is "restartOnly" there — no clean stop, just lazy-start +
        self-healing reconnect)."""
        with self._lock:
            cached_symbols = len(self._ticker_cache)
        return {
            "started": self._started,
            "connected": self._connected,
            "subscribed_pairs": len(self._subscriptions),
            "cached_symbols": cached_symbols,
        }


delta_ticker_manager = _DeltaTickerManager()
