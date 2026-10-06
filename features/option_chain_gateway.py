"""
option_chain_gateway.py
────────────────────────
Shared, rate-limit-safe, single-flight fetcher for Dhan's dedicated live
option-chain REST endpoint (/v2/optionchain), for the index underlyings
algo.simulator's Sensibull-style chain view needs (NIFTY, BANKNIFTY, SENSEX,
FINNIFTY, MIDCPNIFTY).

Why this endpoint over batching /marketfeed/quote (see fetch_full_chain in
live_option_chain_pre_smallstep.py, used elsewhere for trade entry): one
/v2/optionchain call returns every strike's CE+PE — LTP, OI, IV and
broker-computed Greeks — in one response; fetch_full_chain instead resolves
each strike's own token and batches per-token quotes, then computes IV/Greeks
itself via Black-Scholes. Either is API-limit-safe; this one gives Dhan's own
Greeks instead of a locally-computed approximation.

Dhan's documented rate limit for this endpoint (confirmed against
https://dhanhq.co/docs/v2/option-chain/, 2026-09-08): "one unique request
every 3 seconds... you can fetch entire option chain for multiple different
underlying instrument or multiple expiries of same instrument concurrently
every 3 seconds" — i.e. the cooldown is PER (underlying, expiry), not one
account-wide clock. That is a materially different shape than
/marketfeed/quote's ~1 req/sec-per-account limit (see broker_gateway.py's
wait_for_dhan_slot) — serializing every chain fetch behind one shared clock
here would be needlessly slow (100 different chains would queue one after
another) when Dhan's own limit lets them all fetch concurrently. So the rate
gate below is keyed per (underlying_security_id, expiry), not per account.

Pattern (single-flight + TTL cache) mirrors broker_gateway.py's
_dispatch_dhan_quotes_full / _FULL_QUOTE_CACHE / _FULL_QUOTE_INFLIGHT — same
leader/follower approach, applied per chain_key instead of per token:
  - _CHAIN_CACHE      TTL cache (3s, matching Dhan's own cooldown) shared by
                       every caller in the process.
  - _CHAIN_INFLIGHT    leader/follower single-flight per chain_key — N
                       concurrent callers for the identical (underlying,
                       expiry) collapse into one real Dhan call; everyone
                       else attaches to that fetch's Event and reads its
                       result.
  - wait_for_dhan_slot broker_gateway's existing Mongo-backed, cross-process
                       rate gate, reused as-is (no new collection) with a
                       distinct per-chain_key gate id
                       ("optionchain:<underlying>:<expiry>") and this
                       endpoint's own 3s min_interval — this is what keeps
                       two different OS processes (algo.simulator,
                       algo.trade, ...) from both re-fetching the SAME chain
                       inside the same 3s window, while leaving unrelated
                       chain_keys free to fetch in parallel.

Request/response field names ported from Dhan's official docs
(https://dhanhq.co/docs/v2/option-chain/) and cross-checked against
algo.signals/signal_builder/stock_historical/service.py's existing
_get_expiry_list/_get_option_chain_snapshot (that module's own caller only
funnels through the rate gate, no cache/coalescing — fine there since it's
an occasional single backfill call, not something 1000s of live viewers can
hit concurrently for the same chain).
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

import requests

from features.broker_gateway import wait_for_dhan_slot

log = logging.getLogger(__name__)

DHAN_OPTIONCHAIN_URL = "https://api.dhan.co/v2/optionchain"
DHAN_OPTIONCHAIN_EXPIRYLIST_URL = "https://api.dhan.co/v2/optionchain/expirylist"

# Dhan's documented cooldown for this endpoint — see module docstring.
_OPTIONCHAIN_MIN_INTERVAL = 3.0
_RATE_LIMIT_CODES = {"DH-904", "DH-905"}

# Index underlyings use IDX_I (NSE_EQ is for single-stock underlyings —
# see algo.signals' stock-only caller, not applicable to the 5 indices here).
UNDERLYING_SEG = "IDX_I"

# chain_key = (underlying_security_id, expiry) -> (epoch, snapshot)
_CHAIN_CACHE: dict[tuple[int, str], tuple[float, dict[str, Any]]] = {}
_CHAIN_CACHE_TTL = _OPTIONCHAIN_MIN_INTERVAL

# chain_key -> Event, for callers currently fetching that exact chain in this
# process (leader/follower single-flight — see module docstring).
_CHAIN_INFLIGHT: dict[tuple[int, str], threading.Event] = {}
_CHAIN_INFLIGHT_META = threading.Lock()

# Expiry lists change rarely intraday — cache generously.
_EXPIRY_CACHE: dict[int, tuple[float, list[str]]] = {}
_EXPIRY_CACHE_TTL = 300.0  # seconds


def _dhan_credentials(db) -> tuple[str, str]:
    """(access_token, client_id) for the enabled Dhan account — same lookup
    broker_gateway._dhan_client_id_from_config uses."""
    try:
        cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
        access_token = str(cfg.get("access_token") or "").strip()
        client_id = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
        return access_token, client_id
    except Exception:
        return "", ""


def _dhan_post_with_retry(
    url: str,
    body: dict[str, Any],
    access_token: str,
    client_id: str,
    gate_key: str,
    *,
    timeout: float = 15.0,
    _retry: int = 4,
) -> dict[str, Any]:
    """POST to a Dhan /v2/optionchain* endpoint, retrying on rate-limit
    responses. Every attempt waits on wait_for_dhan_slot() first, gated by
    `gate_key` (per chain_key, not per account — see module docstring) so
    this can't blow past Dhan's per-(underlying,expiry) cooldown no matter
    how many processes ask for the same chain around the same time."""
    headers = {"access-token": access_token, "client-id": str(client_id), "Content-Type": "application/json"}
    for attempt in range(_retry):
        wait_for_dhan_slot(_OPTIONCHAIN_MIN_INTERVAL, client_id=gate_key)
        try:
            resp = requests.post(url, json=body, headers=headers, timeout=timeout)
            data = resp.json() if resp.content else {}
        except Exception as exc:
            log.warning("[OPTION CHAIN] request failed url=%s attempt=%d: %s", url, attempt, exc)
            time.sleep(1.0 + attempt)
            continue

        error_code = str((data or {}).get("errorCode") or "").strip()
        if resp.status_code == 429 or error_code in _RATE_LIMIT_CODES:
            log.warning("[OPTION CHAIN] rate-limited url=%s attempt=%d code=%s", url, attempt, error_code)
            time.sleep(1.0 + attempt)
            continue
        return data
    return {}


def get_expiry_list(underlying_security_id: int, db, client_id_hint: str = "") -> list[str]:
    now = time.time()
    cached = _EXPIRY_CACHE.get(underlying_security_id)
    if cached and (now - cached[0]) < _EXPIRY_CACHE_TTL:
        return cached[1]

    access_token, resolved_client_id = _dhan_credentials(db)
    client_id = client_id_hint or resolved_client_id
    if not access_token:
        return []

    gate_key = f"optionchain-expirylist:{underlying_security_id}"
    data = _dhan_post_with_retry(
        DHAN_OPTIONCHAIN_EXPIRYLIST_URL,
        {"UnderlyingScrip": int(underlying_security_id), "UnderlyingSeg": UNDERLYING_SEG},
        access_token, client_id, gate_key,
    )
    expiries = list((data or {}).get("data") or [])
    if expiries:
        _EXPIRY_CACHE[underlying_security_id] = (now, expiries)
    return expiries


def _parse_side(raw: dict[str, Any] | None) -> dict[str, Any]:
    raw = raw or {}
    greeks = raw.get("greeks") or {}
    return {
        "ltp": float(raw.get("last_price") or 0.0),
        "oi": int(raw.get("oi") or 0),
        "volume": int(raw.get("volume") or 0),
        "iv": float(raw.get("implied_volatility") or 0.0) or None,
        "delta": greeks.get("delta"),
        "gamma": greeks.get("gamma"),
        "theta": greeks.get("theta"),
        "vega": greeks.get("vega"),
        "bid": float(raw.get("top_bid_price") or 0.0),
        "ask": float(raw.get("top_ask_price") or 0.0),
    }


def get_option_chain_snapshot(
    underlying_security_id: int, expiry: str, db, client_id_hint: str = "",
) -> dict[str, Any]:
    """Full live chain for one (underlying, expiry) — every strike, both
    CE/PE, in ONE Dhan call. Shared cache + single-flight: concurrent callers
    for the identical chain_key collapse into one real upstream request.

    Returns {"spot_price": float, "strikes": [{"strike", "ce": {...},
    "pe": {...}}, ...]} — empty strikes on any failure (never raises),
    callers treat that the same as "no live data yet".
    """
    chain_key = (int(underlying_security_id), str(expiry)[:10])
    now = time.time()

    cached = _CHAIN_CACHE.get(chain_key)
    if cached and (now - cached[0]) < _CHAIN_CACHE_TTL:
        return cached[1]

    wait_on: threading.Event | None = None
    am_leader = False
    with _CHAIN_INFLIGHT_META:
        cached = _CHAIN_CACHE.get(chain_key)
        if cached and (now - cached[0]) < _CHAIN_CACHE_TTL:
            return cached[1]
        existing_event = _CHAIN_INFLIGHT.get(chain_key)
        if existing_event is not None:
            wait_on = existing_event
        else:
            wait_on = threading.Event()
            _CHAIN_INFLIGHT[chain_key] = wait_on
            am_leader = True

    if not am_leader:
        wait_on.wait(timeout=15.0)
        cached = _CHAIN_CACHE.get(chain_key)
        return cached[1] if cached else {"spot_price": 0.0, "strikes": []}

    try:
        access_token, resolved_client_id = _dhan_credentials(db)
        client_id = client_id_hint or resolved_client_id
        if not access_token:
            snapshot = {"spot_price": 0.0, "strikes": []}
            _CHAIN_CACHE[chain_key] = (time.time(), snapshot)
            return snapshot

        gate_key = f"optionchain:{chain_key[0]}:{chain_key[1]}"
        data = _dhan_post_with_retry(
            DHAN_OPTIONCHAIN_URL,
            {"UnderlyingScrip": chain_key[0], "UnderlyingSeg": UNDERLYING_SEG, "Expiry": chain_key[1]},
            access_token, client_id, gate_key,
        )
        payload = (data or {}).get("data") or {}
        oc = payload.get("oc") or {}
        strikes = [
            {"strike": float(strike_str), "ce": _parse_side(sides.get("ce")), "pe": _parse_side(sides.get("pe"))}
            for strike_str, sides in oc.items()
        ]
        strikes.sort(key=lambda row: row["strike"])
        snapshot = {"spot_price": float(payload.get("last_price") or 0.0), "strikes": strikes}

        _CHAIN_CACHE[chain_key] = (time.time(), snapshot)
        return snapshot
    finally:
        with _CHAIN_INFLIGHT_META:
            ev = _CHAIN_INFLIGHT.pop(chain_key, None)
            if ev is not None:
                ev.set()
