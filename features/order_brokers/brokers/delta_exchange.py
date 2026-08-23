"""
delta_exchange.py
──────────────────
Delta Exchange (BTC/ETH crypto derivatives) broker adapter — implements the
same BrokerAdapter surface (see base.py) as features/dhan_broker.py's
DhanAdapter and features/flattrade_broker.py's FlatTradeAdapter, so order
placement/order-book/positions/quotes work the same way regardless of which
broker a caller is holding. This is the reference module for adding any
*future* broker to this codebase — copy this file's shape, not Dhan's or
FlatTrade's (they predate the documented contract in base.py).

API reference: https://docs.delta.exchange/ (India entity, same v2 REST API).
Every endpoint used below is cited by path next to the method that calls it.

Credentials live in the same `kite_market_config` collection every other
broker's feed credentials live in (doc with broker="deltaExchange") — this is
a *singleton* config (one Delta account for the whole deployment), unlike
Dhan/FlatTrade which are looked up per-trade from `broker_configuration`
(multiple accounts). That's why this file exports its own
get_delta_exchange_instance(db)/​_is_delta_doc(doc) pair instead of being
wired into live_order_manager.get_broker_for_trade — Delta is a different
asset class running alongside Dhan/Kite, not a third interchangeable NSE
option in that same rotation (see algo.simulator/simulator/delta_exchange_
client.py's module docstring, which made the identical call for the
market-data-only client this file supersedes for order-placement purposes).

Authentication (https://docs.delta.exchange/#authentication-strategy):
  Every private (signed) request needs three headers — api-key, signature,
  timestamp — where signature = HMAC-SHA256(api_secret, method + timestamp +
  path + query_string + body), hex-encoded. Delta rejects a signature whose
  timestamp is more than 5 seconds old, so it's computed fresh per request,
  never cached. Market-data endpoints (products/tickers) need none of this.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import socket
import threading
import time

import requests
import urllib3.util.connection as _urllib3_connection

from ..base import BrokerAdapter

log = logging.getLogger(__name__)

# api.india.delta.exchange resolves dual-stack (A + AAAA records) behind a CDN. On
# any host with working outbound IPv6 (most cloud/home connections today), Python's
# default getaddrinfo() puts the IPv6 addresses first and urllib3/requests connects
# via whichever resolves first — so every call here would silently go out over this
# machine's IPv6 address, not its IPv4 one. Delta's API-key IP whitelist only ever
# has the IPv4 address on it, so every *signed* request would fail with
# ip_not_whitelisted_for_api_key even with the IPv4 correctly whitelisted (this bit
# the market-data client this file supersedes — see delta_exchange_client.py's
# identical comment for the confirmed repro). Forcing IPv4 here is the standard
# urllib3 recipe (patching allowed_gai_family, which urllib3.connection's
# create_connection() consults process-wide) — safe globally in this process since
# nothing else this backend talks to (Mongo, Dhan/Kite/FlatTrade REST) is IPv6-only.
_urllib3_connection.allowed_gai_family = lambda: socket.AF_INET

DELTA_REST_BASE = "https://api.india.delta.exchange"
_HTTP_TIMEOUT = 10.0

# Every place_order()/orders()/positions()/quote() call reuses one connection pool
# instead of a fresh TCP+TLS handshake per request — same reasoning as
# dhan_broker.py's module-level _session.
_session = requests.Session()

# Delta quotes option mark_price/best_bid/best_ask *per 1 unit of the underlying*
# (e.g. what an option on a full 1 BTC would cost), not the actual USD debited per
# contract, which only ever represents contract_value of that (0.001 BTC for BTC,
# 0.01 ETH for ETH — see /v2/products' own "contract_value" field). Order `size` is
# a plain contract count and needs no such scaling; this only matters for
# display/quote prices (get_option_chain, quote()). See delta_exchange_client.py's
# identical constant for the independent verification this was checked against.
DELTA_CONTRACT_VALUE: dict[str, float] = {"BTC": 0.001, "ETH": 0.01}

# Our own generic order_type ("LIMIT"/"MARKET"/"SL"/"SL-M" — the same vocabulary
# BrokerAdapter/Dhan/FlatTrade use) -> Delta's own order_type field
# (https://docs.delta.exchange/#place-order). Delta has no separate SL/SL-M
# order_type — a stop order is a plain limit_order/market_order plus
# stop_order_type="stop_loss_order" and a stop_price, so this only maps the base
# order_type; _place_order_body() adds the stop fields separately.
_ORDER_TYPE_TO_DELTA = {"LIMIT": "limit_order", "MARKET": "market_order", "SL": "limit_order", "SL-M": "market_order"}
_STOP_ORDER_TYPES = ("SL", "SL-M")

# Our validity ("DAY"/"IOC") -> Delta's time_in_force
# (https://docs.delta.exchange/#place-order: "gtc"/"ioc"/"fok").
_VALIDITY_TO_DELTA = {"DAY": "gtc", "IOC": "ioc"}

# Delta order `state` (https://docs.delta.exchange/#get-active-orders /
# #get-order-history) -> Kite-shaped status every adapter in this codebase
# reports in (see base.py's module docstring). "pending" is a stop order that
# hasn't triggered yet — Kite's own "TRIGGER PENDING" is the closest existing
# vocabulary for that, not a generic "OPEN".
_DELTA_STATE_TO_KITE = {
    "open": "OPEN",
    "pending": "TRIGGER PENDING",
    "closed": "COMPLETE",
    "cancelled": "CANCELLED",
}


def get_delta_credentials(db) -> dict | None:
    """Reads the deltaExchange broker doc from kite_market_config. Returns
    None if not configured/enabled — callers should treat that as
    "credentials not set up yet", not raise."""
    doc = db["kite_market_config"].find_one({"broker": "deltaExchange", "enabled": True})
    if not doc:
        return None
    return {
        "api_key": doc.get("api_key", ""),
        "api_secret": doc.get("api_secret", ""),
        "user_id": doc.get("user_id", ""),
    }


def _public_get(path: str, params: dict | None = None) -> dict:
    """Unsigned GET — for the market-data endpoints (products/tickers), which
    Delta serves without authentication."""
    resp = _session.get(f"{DELTA_REST_BASE}{path}", params=params or {}, timeout=_HTTP_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


# ── Product lookup cache ────────────────────────────────────────────────────
# place_order/modify_order/cancel_order all need a numeric product_id, but every
# caller in this codebase (order_execution.place_broker_order, algo.order/api.py's
# /broker/place route) only ever has the human tradingsymbol (e.g. "C-BTC-45000-
# 300824" or "BTCUSD") — the same convention Dhan/FlatTrade orders use. Product
# metadata (id, contract_value) is effectively static for a live symbol's lifetime,
# so this is cached with a long TTL instead of hitting GET /v2/products/{symbol}
# on every single order call. Same lock+dict+TTL pattern zerodha_broker.py's
# _instruments_cache uses.
_PRODUCT_CACHE: dict[str, tuple[float, dict]] = {}
_PRODUCT_CACHE_TTL = 3600.0
_product_cache_lock = threading.Lock()


def _get_product(symbol: str) -> dict | None:
    """GET /v2/products/{symbol} (https://docs.delta.exchange/#get-product) —
    resolves a tradingsymbol to Delta's product object (id, contract_value,
    contract_type, ...). Cached; returns None for an unknown/expired symbol
    rather than raising, so callers can produce a clear "symbol not found"
    error instead of an opaque HTTP 404 traceback."""
    now = time.monotonic()
    with _product_cache_lock:
        cached = _PRODUCT_CACHE.get(symbol)
        if cached and (now - cached[0]) < _PRODUCT_CACHE_TTL:
            return cached[1]
    try:
        data = _public_get(f"/v2/products/{symbol}")
    except Exception as exc:
        log.warning("[delta] product lookup failed symbol=%s: %s", symbol, exc)
        return None
    product = data.get("result") if data.get("success") else None
    if product:
        with _product_cache_lock:
            _PRODUCT_CACHE[symbol] = (now, product)
    return product


class DeltaExchangeAdapter(BrokerAdapter):
    def __init__(self, api_key: str, api_secret: str):
        self.api_key = api_key
        self.api_secret = api_secret

    # ── signing ──────────────────────────────────────────────────────────────

    def _signed_headers(self, method: str, path: str, query: str, payload: str) -> dict:
        """https://docs.delta.exchange/#authentication-strategy — HMAC-SHA256
        over method + timestamp + path + query_string + body, hex digest."""
        timestamp = str(int(time.time()))
        message = method + timestamp + path + query + payload
        signature = hmac.new(self.api_secret.encode(), message.encode(), hashlib.sha256).hexdigest()
        return {
            "api-key": self.api_key,
            "signature": signature,
            "timestamp": timestamp,
            "Content-Type": "application/json",
            "User-Agent": "algo-admin-order-brokers/1.0",
        }

    def _signed_request(self, method: str, path: str, *, params: dict | None = None, body: dict | None = None) -> dict:
        import json as _json

        query = ""
        if params:
            # Delta signs the query string exactly as sent on the wire (leading
            # "?", in insertion order) — requests itself builds the URL the same
            # way when `params` is a plain dict, so this has to match that
            # construction exactly or every signed GET/DELETE with params fails
            # signature verification even with a correct secret.
            from urllib.parse import urlencode
            query = "?" + urlencode(params)
        payload = _json.dumps(body) if body is not None else ""
        headers = self._signed_headers(method, path, query, payload)
        resp = _session.request(
            method, f"{DELTA_REST_BASE}{path}", params=params or {}, data=payload or None,
            headers=headers, timeout=_HTTP_TIMEOUT,
        )
        try:
            data = resp.json()
        except ValueError:
            raise Exception(f"Delta {method} {path} failed: HTTP {resp.status_code} (non-JSON body) {resp.text[:200]}")
        if not data.get("success"):
            error = data.get("error") or {}
            code = error.get("code") or error.get("message") or data.get("error") or f"HTTP {resp.status_code}"
            context = error.get("context") or {}
            raise Exception(f"Delta {method} {path} failed: {code} {context}".strip())
        return data

    # ── leverage ─────────────────────────────────────────────────────────────
    # Leverage on Delta is NOT part of an order — it's a separate, per-(account,
    # product) setting (https://docs.delta.exchange/#get-order-leverage /
    # #change-order-leverage) that stays in effect for every order on that
    # product until something explicitly changes it again. A product with no
    # leverage ever set for this account defaults to its own `default_leverage`
    # field (confirmed live: a fresh BTCUSD/BTC-option product both read back
    # "200" — Delta's own default for BTC — with no leverage call ever made).

    def get_leverage(self, tradingsymbol: str) -> int:
        """GET /v2/products/{product_id}/orders/leverage — current leverage
        set for this product on this account, right now (not what the product
        catalog's own default_leverage says, which only matters until the
        first time this ever gets set)."""
        prod = _get_product(tradingsymbol)
        if not prod:
            raise Exception(f"Delta GetLeverage failed: unknown/expired product symbol '{tradingsymbol}'")
        data = self._signed_request("GET", f"/v2/products/{prod['id']}/orders/leverage")
        result = data.get("result") or {}
        return int(float(result.get("leverage") or 0))

    def set_leverage(self, tradingsymbol: str, leverage: int) -> int:
        """POST /v2/products/{product_id}/orders/leverage. Returns the leverage
        Delta actually confirmed (echoed back in the response), not just the
        requested value — a rejected/clamped request (e.g. above the product's
        max) would otherwise look like it silently succeeded."""
        prod = _get_product(tradingsymbol)
        if not prod:
            raise Exception(f"Delta SetLeverage failed: unknown/expired product symbol '{tradingsymbol}'")
        data = self._signed_request("POST", f"/v2/products/{prod['id']}/orders/leverage", body={"leverage": str(int(leverage))})
        result = data.get("result") or {}
        return int(float(result.get("leverage") or leverage))

    def set_auto_topup(self, tradingsymbol: str, auto_topup: bool) -> None:
        """PUT /v2/positions/auto_topup (https://docs.delta.exchange/#change-position-margin-mode,
        confirmed against Delta's own docs — {"product_id": <int>, "auto_topup": <bool>}).

        Isolated-margin positions on Delta inherit the ACCOUNT-level auto-topup flag by
        default; this overrides it per-product. When enabled, Delta automatically
        replenishes this position's margin from account balance as it approaches
        liquidation instead of letting it liquidate — see the module docstring's own
        note on why every order this codebase places through Delta wants this on."""
        prod = _get_product(tradingsymbol)
        if not prod:
            raise Exception(f"Delta SetAutoTopup failed: unknown/expired product symbol '{tradingsymbol}'")
        self._signed_request("PUT", "/v2/positions/auto_topup", body={"product_id": prod["id"], "auto_topup": bool(auto_topup)})

    # ── order placement ──────────────────────────────────────────────────────

    def _place_order_body(
        self,
        product: dict,
        transaction_type: str,
        quantity: int,
        order_type: str,
        price: float,
        trigger_price: float,
        validity: str,
        client_order_id: str | None,
        reduce_only: bool,
        post_only: bool,
    ) -> dict:
        delta_order_type = _ORDER_TYPE_TO_DELTA.get(order_type, "limit_order")
        is_market = delta_order_type == "market_order"
        body: dict = {
            "product_id": product["id"],
            "product_symbol": product.get("symbol", ""),
            "side": "buy" if str(transaction_type).upper() == "BUY" else "sell",
            "size": int(quantity),
            "order_type": delta_order_type,
            "reduce_only": bool(reduce_only),
            "client_order_id": client_order_id or f"algo_{int(time.time() * 1000)}",
        }
        # time_in_force ("gtc"/"ioc") and post_only both describe how an order rests in the
        # book — neither concept applies to a market order (it either fills immediately
        # against whatever liquidity exists, or the unfilled remainder is simply gone; it
        # never "rests"). Delta's own docs don't spell out whether sending these alongside
        # order_type="market_order" is tolerated or rejected outright — rather than guess
        # (and risk a live market order being rejected for a field that made no sense to
        # send in the first place), they're only included for limit_order, where they're
        # both meaningful and already proven working (see the module's live order tests).
        if not is_market:
            body["time_in_force"] = _VALIDITY_TO_DELTA.get(str(validity or "DAY").upper(), "gtc")
            body["post_only"] = bool(post_only)
        if delta_order_type == "limit_order":
            body["limit_price"] = str(round(float(price or 0), 8))
        if order_type in _STOP_ORDER_TYPES:
            body["stop_order_type"] = "stop_loss_order"
            body["stop_price"] = str(round(float(trigger_price or 0), 8))
        return body

    def place_order(
        self,
        tradingsymbol: str,
        exchange: str,
        transaction_type: str,
        quantity: int,
        order_type: str,
        product: str,
        variety: str = "regular",   # noqa: ARG002 — accepted only for BrokerAdapter signature parity, Delta has no variety concept
        price: float = 0.0,
        trigger_price: float = 0.0,
        validity: str = "DAY",
        client_order_id: str | None = None,
        reduce_only: bool = False,
        post_only: bool = False,
        leverage: int | None = None,
        auto_topup: bool | None = None,
        **_ignored,
    ) -> str:
        """POST /v2/orders (https://docs.delta.exchange/#place-order).

        `tradingsymbol` is Delta's own product symbol (e.g. "BTCUSD" for the
        perpetual, "C-BTC-45000-300824" for an option) — resolved to a
        product_id via _get_product() since Delta's order API is keyed by
        product_id, not symbol. `exchange`/`product` (Kite/Dhan's
        exchange-segment and margin-product concepts) don't apply to Delta and
        are accepted only so this method's signature matches every other
        adapter's — see base.py.

        `leverage`: Delta has no per-order leverage field (see set_leverage's
        docstring) — when given, this sets the product's account-wide leverage
        BEFORE placing the order, so the order actually executes under it
        rather than whatever was left over from a previous order/manual UI
        change. Skipped when the product is already at the requested leverage
        (one extra GET, avoided on every repeat order at the same leverage).
        Raises rather than places the order if the leverage change itself
        fails — placing anyway would silently execute under the WRONG
        leverage, a real liquidation-risk difference, not a cosmetic one.

        `auto_topup`: same "no per-order field, it's a product-level setting" story
        as leverage (see set_auto_topup's docstring) — but applied AFTER the order
        goes in, not before: unlike leverage (which changes how THIS order margins),
        auto-topup only matters once a position actually exists, and Delta's
        auto_topup endpoint is idempotent/harmless to call on a product with no
        position yet anyway. Best-effort — logged, not raised, on failure: the order
        itself already placed successfully by this point, and losing auto-topup
        protection is a real but non-blocking risk, not a reason to make an
        otherwise-successful order call look like it failed.
        """
        prod = _get_product(tradingsymbol)
        if not prod:
            raise Exception(f"Delta PlaceOrder failed: unknown/expired product symbol '{tradingsymbol}'")

        if leverage is not None:
            current = self.get_leverage(tradingsymbol)
            if current != int(leverage):
                confirmed = self.set_leverage(tradingsymbol, leverage)
                if confirmed != int(leverage):
                    raise Exception(f"Delta PlaceOrder failed: requested {leverage}x leverage but Delta confirmed {confirmed}x — order NOT placed.")

        body = self._place_order_body(
            prod, transaction_type, quantity, order_type, price, trigger_price,
            validity, client_order_id, reduce_only, post_only,
        )
        log.info("[DELTA PLACE_ORDER] payload=%s", body)
        data = self._signed_request("POST", "/v2/orders", body=body)
        result = data.get("result") or {}
        order_id = str(result.get("id") or "")

        if auto_topup is not None:
            try:
                self.set_auto_topup(tradingsymbol, auto_topup)
            except Exception:
                log.warning("[DELTA PLACE_ORDER] auto_topup=%s failed for %s (order %s still placed)", auto_topup, tradingsymbol, order_id, exc_info=True)

        return order_id

    # ── modify_order ─────────────────────────────────────────────────────────

    def modify_order(
        self,
        variety: str = "regular",   # noqa: ARG002 — ignored, Delta has no variety concept
        order_id: str = "",
        order_type: str = "LIMIT",
        quantity: int | None = None,
        price: float = 0.0,
        trigger_price: float = 0.0,
        validity: str = "DAY",     # noqa: ARG002 — Delta's edit-order endpoint can't change time_in_force
        exchange: str = "",        # noqa: ARG002 — no exchange concept on Delta
        tradingsymbol: str = "",
    ) -> str:
        """PUT /v2/orders (https://docs.delta.exchange/#edit-order). Delta's
        edit endpoint only accepts limit_price/size/stop_price/trail_amount/
        mmp/post_only — order_type/side/product can't be changed in place
        (cancel + re-place instead), so order_type here is only used to decide
        whether `price` maps to limit_price or is dropped (a MARKET order has
        no price to modify)."""
        if not order_id:
            raise Exception("Delta ModifyOrder failed: order_id is required")
        prod = _get_product(tradingsymbol) if tradingsymbol else None
        if not prod:
            raise Exception(f"Delta ModifyOrder failed: unknown/expired product symbol '{tradingsymbol}'")

        body: dict = {"id": int(order_id), "product_id": prod["id"]}
        if _ORDER_TYPE_TO_DELTA.get(order_type, "limit_order") == "limit_order":
            body["limit_price"] = str(round(float(price or 0), 8))
        if order_type in _STOP_ORDER_TYPES:
            body["stop_price"] = str(round(float(trigger_price or 0), 8))
        if quantity is not None:
            body["size"] = int(quantity)

        data = self._signed_request("PUT", "/v2/orders", body=body)
        result = data.get("result") or {}
        return str(result.get("id") or order_id)

    # ── cancel_order ─────────────────────────────────────────────────────────

    def cancel_order(self, variety: str = "regular", order_id: str = "") -> str:
        """DELETE /v2/orders (https://docs.delta.exchange/#cancel-order).
        Delta's docs example always sends product_id alongside id, so this
        resolves it from the live order book first (no tradingsymbol reaches
        this method — see algo.order/api.py's /broker/cancel route, which
        only ever forwards variety+order_id, matching Dhan/FlatTrade's own
        cancel_order signature) rather than guessing at an id-only cancel."""
        if not order_id:
            raise Exception("Delta CancelOrder failed: order_id is required")
        product_id = None
        for o in self.orders():
            if str(o.get("order_id") or "") == str(order_id):
                product_id = o.get("_product_id")
                break

        body: dict = {"id": int(order_id)}
        if product_id is not None:
            body["product_id"] = product_id
        data = self._signed_request("DELETE", "/v2/orders", body=body)
        result = data.get("result") or {}
        return str(result.get("id") or order_id)

    # ── orders ───────────────────────────────────────────────────────────────

    def _order_row(self, o: dict) -> dict:
        size = int(o.get("size") or 0)
        unfilled = int(o.get("unfilled_size") or 0)
        state = str(o.get("state") or "").strip().lower()
        order_type = str(o.get("order_type") or "").strip().lower()
        has_stop = bool(o.get("stop_order_type"))
        if order_type == "limit_order":
            display_type = "SL" if has_stop else "Limit"
        elif order_type == "market_order":
            display_type = "SL-M" if has_stop else "Market"
        else:
            display_type = order_type or "Limit"

        created_at_us = o.get("created_at")
        try:
            order_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(int(created_at_us) / 1_000_000)) if created_at_us else ""
        except (TypeError, ValueError):
            order_time = str(created_at_us or "")

        avg_price = float(o.get("average_fill_price") or 0)
        return {
            "order_id": str(o.get("id") or ""),
            "status": _DELTA_STATE_TO_KITE.get(state, "OPEN"),
            "average_price": avg_price,
            "price": float(o.get("limit_price") or 0),
            "trigger_price": float(o.get("stop_price") or 0),
            "filled_quantity": max(size - unfilled, 0),
            "quantity": size,
            "tradingsymbol": str(o.get("product_symbol") or ""),
            "exchange": "",
            "transaction_type": str(o.get("side") or "").upper(),
            "product": "MARGIN",
            "last_price": avg_price or float(o.get("limit_price") or 0),
            "status_message": str(o.get("cancellation_reason") or ""),
            "order_type": display_type,
            "order_time": order_time,
            # Internal-only field (leading underscore, not part of the
            # documented BrokerAdapter order-dict shape) — lets cancel_order()
            # resolve product_id from a previous orders() call without a
            # second round trip or re-parsing product_symbol itself.
            "_product_id": o.get("product_id"),
        }

    def orders(self) -> list[dict]:
        """Merges GET /v2/orders (open + pending) and GET /v2/orders/history
        (closed + cancelled, most recent page) into one Kite-shaped list — same
        "every one of today's orders in one call regardless of status" contract
        DhanAdapter.orders() and FlatTradeAdapter's PositionBook-style calls
        already provide, since order_execution.place_broker_order() and the
        Orders-tab endpoint both expect to find an order by id in a single
        orders() result without knowing its status up front."""
        rows: list[dict] = []
        try:
            active = self._signed_request("GET", "/v2/orders", params={"states": "open,pending"})
            rows.extend(self._order_row(o) for o in (active.get("result") or []))
        except Exception as exc:
            log.warning("[delta orders] active fetch failed: %s", exc)
        try:
            history = self._signed_request("GET", "/v2/orders/history", params={"page_size": 200})
            rows.extend(self._order_row(o) for o in (history.get("result") or []))
        except Exception as exc:
            log.warning("[delta orders] history fetch failed: %s", exc)
        return rows

    # ── positions ────────────────────────────────────────────────────────────

    def positions(self) -> list[dict]:
        """GET /v2/positions/margined — lists every open margined (derivatives)
        position on the account in one call (confirmed live against Delta's
        India API; the plain /v2/positions endpoint requires a product_id
        filter per Delta's docs, which would mean knowing every open product
        up front just to list positions). Kite-shaped: quantity is signed
        (positive = long, positive size already is on Delta; negative = short),
        same convention FlatTradeAdapter.positions() uses."""
        try:
            data = self._signed_request("GET", "/v2/positions/margined")
        except Exception as exc:
            log.warning("[delta positions] fetch failed: %s", exc)
            return []
        out = []
        for p in data.get("result") or []:
            size = float(p.get("size") or 0)
            if size == 0:
                continue
            out.append({
                "tradingsymbol": str(p.get("product_symbol") or ""),
                "exchange": "",
                "quantity": int(size),
                "average_price": float(p.get("entry_price") or 0),
                "last_price": float(p.get("mark_price") or 0),
                "product": "MARGIN",
                # Extra fields beyond the documented shape — Delta-specific,
                # additive only (every consumer already reads dicts, not
                # dataclasses, so extra keys are harmless to callers written
                # against the plain Kite-shaped subset).
                "pnl": float(p.get("unrealized_pnl") or p.get("pnl") or 0),
                "liquidation_price": float(p.get("liquidation_price") or 0),
            })
        return out

    # ── quote ────────────────────────────────────────────────────────────────

    def quote(self, symbols: list[str]) -> dict:
        """GET /v2/tickers/{symbol} per symbol (public — no signing needed).
        One-level depth (best_bid/best_ask + size), same shape
        FlatTradeAdapter.quote() returns for a broker with only top-of-book
        available. `symbols` may be plain Delta product symbols ("BTCUSD") or
        "EXCHANGE:SYMBOL" strings (Dhan/FlatTrade's convention) — only the
        part after the last ':' is used, since Delta has no exchange concept."""
        result: dict = {}
        for sym_key in symbols or []:
            symbol = sym_key.rsplit(":", 1)[-1]
            try:
                data = _public_get(f"/v2/tickers/{symbol}")
            except Exception as exc:
                log.debug("[delta quote] fetch failed symbol=%s: %s", symbol, exc)
                result[sym_key] = {"last_price": 0.0, "upper_circuit": 0.0, "lower_circuit": 0.0, "depth": {"buy": [], "sell": []}}
                continue
            ticker = data.get("result") if data.get("success") else None
            if not ticker:
                result[sym_key] = {"last_price": 0.0, "upper_circuit": 0.0, "lower_circuit": 0.0, "depth": {"buy": [], "sell": []}}
                continue
            quotes = ticker.get("quotes") or {}
            bid = float(quotes.get("best_bid") or 0)
            ask = float(quotes.get("best_ask") or 0)
            result[sym_key] = {
                "last_price": float(ticker.get("mark_price") or ticker.get("close") or 0),
                "upper_circuit": 0.0,
                "lower_circuit": 0.0,
                "depth": {
                    "buy": [{"price": bid, "quantity": int(float(quotes.get("bid_size") or 0))}] if bid > 0 else [],
                    "sell": [{"price": ask, "quantity": int(float(quotes.get("ask_size") or 0))}] if ask > 0 else [],
                },
            }
        return result

    # ── account ──────────────────────────────────────────────────────────────

    def verify_credentials(self) -> dict:
        """Delta has no TOTP/session-login flow to replay daily like Dhan's —
        its API key + secret are permanent, every request signed fresh
        per-call. So "verify" here means "confirm the stored credentials
        actually authenticate" via a real signed GET (wallet balances), not
        refresh an expiring token."""
        try:
            data = self._signed_request("GET", "/v2/wallet/balances")
        except Exception as exc:
            message = f"Delta credential check failed: {exc}"
            log.warning("[delta verify] %s", message)
            return {"ok": False, "message": message}
        balances = data.get("result") or []
        message = f"Delta API credentials verified ({len(balances)} wallet balance(s) readable)."
        log.info("[delta verify] %s", message)
        return {"ok": True, "message": message}

    # ── market data (public — no signing required) ──────────────────────────
    # Delta is a separate asset class running alongside NSE brokers, not an
    # interchangeable alternative to them (see module docstring) — its own
    # option-chain/futures/expiry data has no Kite/Dhan equivalent to shape
    # against, so these keep Delta's own natural shapes rather than forcing a
    # Kite-style response.

    def list_products(self, underlying: str, contract_types: str = "call_options,put_options") -> list[dict]:
        """GET /v2/products (https://docs.delta.exchange/#get-products) — live
        products for one underlying, filtered by contract type."""
        data = _public_get("/v2/products", {
            "contract_types": contract_types,
            "underlying_asset_symbols": underlying,
            "states": "live",
        })
        return data.get("result", []) if data.get("success") else []

    def list_expiries(self, underlying: str) -> list[str]:
        """Sorted expiry dates (DD-MM-YYYY) derived from the live option
        product list's symbol suffix (DDMMYY) — Delta has no dedicated
        "list expiries" endpoint."""
        seen: dict[str, str] = {}
        for p in self.list_products(underlying):
            suffix = str(p.get("symbol", "")).rsplit("-", 1)[-1]
            if len(suffix) != 6 or not suffix.isdigit():
                continue
            dd, mm, yy = suffix[0:2], suffix[2:4], suffix[4:6]
            seen[suffix] = f"{dd}-{mm}-20{yy}"
        return [seen[k] for k in sorted(seen.keys())]

    def _leg_row(self, ticker: dict, contract_value: float) -> dict:
        quotes = ticker.get("quotes") or {}
        greeks = ticker.get("greeks") or {}
        return {
            "symbol": ticker.get("symbol", ""),
            "product_id": ticker.get("product_id"),
            "strike": float(ticker.get("strike_price") or 0),
            # Real per-contract USD (raw mark_price/quote * contract_value) — see
            # DELTA_CONTRACT_VALUE's comment.
            "ltp": float(ticker.get("mark_price") or 0) * contract_value,
            "bid": float(quotes.get("best_bid") or 0) * contract_value,
            "ask": float(quotes.get("best_ask") or 0) * contract_value,
            "iv": float(quotes.get("mark_iv") or 0),
            "delta": float(greeks.get("delta") or 0),
            "gamma": float(greeks.get("gamma") or 0),
            "theta": float(greeks.get("theta") or 0),
            "vega": float(greeks.get("vega") or 0),
            "oi": float(ticker.get("oi") or 0),
            "volume": float(ticker.get("volume") or 0),
        }

    def get_option_chain(self, underlying: str, expiry: str = "") -> dict:
        """Cold REST option chain fetch — GET /v2/tickers filtered by
        underlying + expiry_date. Resolves the nearest live expiry when none
        is given. (A caller wanting live, push-updated chain data should use
        algo.simulator's websocket-backed delta_exchange_router.py instead —
        this method is the plain REST fetch every adapter in this package
        exposes for market data, not a replacement for that cache.)"""
        expiries = self.list_expiries(underlying)
        if not expiries:
            return {"underlying": underlying, "expiry": "", "expiries": [], "spot_price": 0.0,
                    "atm_strike": 0.0, "strike_interval": 0.0, "chain": {"CE": [], "PE": []}}
        resolved_expiry = expiry or expiries[0]
        contract_value = DELTA_CONTRACT_VALUE.get(underlying, 1.0)

        data = _public_get("/v2/tickers", {
            "contract_types": "call_options,put_options",
            "underlying_asset_symbols": underlying,
            "expiry_date": resolved_expiry,
        })
        tickers = data.get("result", []) if data.get("success") else []

        ce_rows, pe_rows, spot_price = [], [], 0.0
        for t in tickers:
            if t.get("contract_type") == "call_options":
                ce_rows.append(self._leg_row(t, contract_value))
            elif t.get("contract_type") == "put_options":
                pe_rows.append(self._leg_row(t, contract_value))
            greeks = t.get("greeks") or {}
            if greeks.get("spot"):
                spot_price = float(greeks["spot"])
            elif t.get("spot_price"):
                spot_price = float(t["spot_price"])
        ce_rows.sort(key=lambda r: r["strike"])
        pe_rows.sort(key=lambda r: r["strike"])

        strikes = sorted({r["strike"] for r in ce_rows + pe_rows})
        atm_strike = min(strikes, key=lambda s: abs(s - spot_price)) if strikes and spot_price else 0.0
        strike_interval = min((b - a for a, b in zip(strikes, strikes[1:])), default=0.0) if len(strikes) > 1 else 0.0

        return {
            "underlying": underlying,
            "expiry": resolved_expiry,
            "expiries": expiries,
            "spot_price": spot_price,
            "atm_strike": atm_strike,
            "strike_interval": strike_interval,
            "chain": {"CE": ce_rows, "PE": pe_rows},
        }

    def get_perpetual_ticker(self, underlying: str) -> dict:
        """The single perpetual future Delta lists per underlying —
        {underlying}USD, no expiry/strike ladder like NSE F&O."""
        data = _public_get(f"/v2/tickers/{underlying}USD")
        result = data.get("result") if data.get("success") else None
        if not result:
            return {"symbol": f"{underlying}USD", "ltp": 0.0}
        return {
            "symbol": result.get("symbol", f"{underlying}USD"),
            "ltp": float(result.get("mark_price") or 0),
            "open": float(result.get("open") or 0),
        }

    @staticmethod
    def get_usd_inr_rate() -> float:
        """Delta's positions/pnl are all USD-settled even for the India
        entity; there is no INR-native field. open.er-api.com (no key, no
        rate limit at this volume), cached with a long TTL since USD/INR
        doesn't move enough intraday to matter for a P&L display, with a
        hardcoded fallback so a crypto page never hard-fails just because
        forex is unreachable."""
        cache = DeltaExchangeAdapter._usd_inr_cache
        if cache and (time.time() - cache.get("fetched_at", 0)) < 3600.0:
            return cache["rate"]
        try:
            resp = _session.get("https://open.er-api.com/v6/latest/USD", timeout=_HTTP_TIMEOUT)
            rate = float(resp.json()["rates"]["INR"])
            if rate > 0:
                cache["rate"] = rate
                cache["fetched_at"] = time.time()
                return rate
        except Exception as exc:
            log.warning("[delta usd-inr] rate fetch failed, using fallback: %s", exc)
        return cache.get("rate", 87.0)

    _usd_inr_cache: dict = {}


# ── Factory ──────────────────────────────────────────────────────────────────

def get_delta_exchange_instance(db) -> DeltaExchangeAdapter | None:
    """Same shape as get_dhan_instance()/get_flattrade_instance() — reads
    credentials fresh from Mongo (no in-process caching of the secret) and
    returns None rather than raising when Delta isn't configured/enabled."""
    creds = get_delta_credentials(db)
    if not creds or not creds.get("api_key") or not creds.get("api_secret"):
        return None
    return DeltaExchangeAdapter(api_key=creds["api_key"], api_secret=creds["api_secret"])


def _is_delta_doc(doc: dict) -> bool:
    """Mirrors dhan_broker._is_dhan_doc / flattrade_broker._is_flattrade_doc.
    Used against broker_configuration docs (the per-account store, distinct
    from Delta's older singleton kite_market_config doc — see
    get_delta_exchange_instance's docstring) by algo.order/crypto_order_
    router.py's _resolve_delta_adapter and live_order_manager.get_broker_
    for_trade's Delta branch."""
    name = str(doc.get("broker") or doc.get("name") or "").lower()
    icon = str(doc.get("broker_icon") or "").lower()
    return "delta" in name or "delta" in icon
