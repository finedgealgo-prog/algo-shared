"""
crypto_algo_trade_sync.py
───────────────────────────
Mirrors an algo.trade crypto (Delta Exchange, BTC/ETH) live/fast-forward/
forward-test trade into a crypto_simulator_strategy document, so it can be
viewed on the existing, already-working crypto Analysis/payoff page
(algo-admin's CryptoTradeNew.tsx, served from GET /simulator/crypto-paper-
trade/strategies/{id} — algo.simulator/simulator/crypto_paper_trade_router.py).

Why a sync/mirror instead of teaching that page to read algo_trades directly:
crypto_simulator_strategy's shape (positions: [{type, option_type, strike,
expiry, token, entry_price, lots, lot_size, quantity, exited, ...}]) is
structurally different from algo_trades' shape (legs: [ids] pointing into
algo_trade_positions_history, with position/option/expiry_date/entry_trade
nested dicts) — building a live dual-shape reader into that endpoint would
mean either the endpoint or the frontend's leg-mapping needs two parallel
code paths. Mirroring into the shape that already works end-to-end (payoff
math, live LTP via the crypto live-quotes socket, position display) is the
lower-risk option — the crypto analysis page's own code is completely
unmodified, this only ever adds one more document for it to naturally find.

This module lives in shared/features/ (not algo.simulator) since it's the
sync's WRITE side and needs calling from algo.trade's own entry pipeline;
shared/features/ must not import FROM algo.simulator (established elsewhere
this session), so the small amount of portfolio/strategy-insert logic
crypto_paper_trade_router.py already has is duplicated here in adapted form
rather than cross-imported — same precedent as delta_event.py not reaching
into algo.simulator-only modules.

source_algo_trade_id (custom field on the synced doc) makes re-sync
idempotent — a second sync call for the same algo_trades trade_id updates
the existing mirror instead of creating a duplicate strategy every tick.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

log = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))

CRYPTO_PORTFOLIO_COLLECTION = "crypto_simulator_portfolio"
CRYPTO_STRATEGY_COLLECTION = "crypto_simulator_strategy"


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ddmmyyyy_to_iso(raw: str) -> str:
    """algo_trades leg expiry_date is "DD-MM-YYYY HH:MM:SS" (see
    algo_trade_positions_history sample) — crypto_simulator_strategy
    positions store plain "YYYY-MM-DD"."""
    text = str(raw or "").strip()
    date_part = text.split(" ", 1)[0] if " " in text else text
    parts = date_part.split("-")
    if len(parts) == 3 and len(parts[0]) == 2 and len(parts[2]) == 4:
        dd, mm, yyyy = parts
        return f"{yyyy}-{mm}-{dd}"
    return date_part  # already ISO, or unrecognized — pass through rather than guess


def _leg_to_position(leg: dict) -> dict:
    entry_trade = leg.get("entry_trade") or {}
    exit_trade = leg.get("exit_trade") or {}
    lots = leg.get("lot_config_value") or leg.get("quantity") or 1
    lot_size = leg.get("lot_size") or 1
    return {
        "type": "Sell" if "sell" in str(leg.get("position") or "").lower() else "Buy",
        "option_type": "Call" if str(leg.get("option") or "").upper() == "CE" else "Put",
        "strike": leg.get("strike"),
        "expiry": _ddmmyyyy_to_iso(leg.get("expiry_date") or ""),
        "token": str(leg.get("symbol") or leg.get("token") or ""),
        "entry_price": entry_trade.get("price"),
        "entry_time": entry_trade.get("traded_timestamp") or leg.get("entry_timestamp"),
        "lots": lots,
        "lot_size": lot_size,
        "quantity": float(lots) * float(lot_size),
        "exited": bool(exit_trade),
        "exit_price": exit_trade.get("price") if exit_trade else None,
        "exit_time": exit_trade.get("traded_timestamp") if exit_trade else None,
        "pnl": None,
        "pnl_pct": None,
        "order_type": None,
    }


def sync_algo_trade_to_crypto_simulator(db, trade_id: str) -> str | None:
    """
    Mirrors algo_trades[trade_id] (must be a Delta/crypto trade) into
    crypto_simulator_strategy. Returns the synced strategy's _id (str) on
    success, None if the trade isn't found, isn't crypto, or has no legs
    yet (nothing to show on a payoff chart before entry).

    Safe to call repeatedly (e.g. once per successful entry) — upserts by
    source_algo_trade_id rather than inserting a new strategy each time.
    """
    from features.delta_event import normalize_crypto_underlying, get_spot_price

    trade = db._db["algo_trades"].find_one({"_id": trade_id})
    if not trade:
        return None
    raw_ticker = str(
        (trade.get("strategy") or {}).get("Ticker")
        or (trade.get("config") or {}).get("Ticker")
        or trade.get("ticker") or ""
    )
    underlying = normalize_crypto_underlying(raw_ticker)
    if not underlying:
        return None

    from bson import ObjectId
    from bson.errors import InvalidId

    leg_object_ids = []
    for lid in (trade.get("legs") or []):
        try:
            leg_object_ids.append(ObjectId(str(lid)))
        except (InvalidId, TypeError):
            continue
    if not leg_object_ids:
        return None
    legs = list(db._db["algo_trade_positions_history"].find({"_id": {"$in": leg_object_ids}}))
    if not legs:
        return None
    positions = [_leg_to_position(leg) for leg in legs]

    try:
        spot_price = get_spot_price(underlying)
    except Exception:
        spot_price = 0.0

    user_id = trade.get("user_id")
    portfolio_name = f"AlgoTrade Sync — {(trade.get('portfolio') or {}).get('group_name') or trade.get('name') or 'Untitled'}"

    portfolio_col = db._db[CRYPTO_PORTFOLIO_COLLECTION]
    strategy_col = db._db[CRYPTO_STRATEGY_COLLECTION]

    portfolio = portfolio_col.find_one(
        {"name": portfolio_name, "$or": [{"user_id": user_id}, {"user_id": {"$exists": False}}]},
        {"_id": 1},
    )
    if not portfolio:
        inserted = portfolio_col.insert_one({
            "name": portfolio_name,
            "created_at": _now_iso(),
            "user_id": user_id,
        })
        portfolio_id = inserted.inserted_id
    else:
        portfolio_id = portfolio["_id"]

    now_iso = _now_iso()
    doc_fields: dict[str, Any] = {
        "portfolio_id": str(portfolio_id),
        "portfolio_name": portfolio_name,
        "strategy_name": str(trade.get("name") or "Synced AlgoTrade Strategy"),
        "instrument": underlying.lower(),
        "spot_price": spot_price or None,
        "positions": positions,
        "mode": "live" if trade.get("activation_mode") == "live" else "paper",
        "execution_mode": "regular",
        "user_id": user_id,
        "status": 2 if all(p["exited"] for p in positions) else 1,
        "source_algo_trade_id": str(trade_id),
        "source_activation_mode": str(trade.get("activation_mode") or ""),
        "synced_at": now_iso,
    }

    existing = strategy_col.find_one({"source_algo_trade_id": str(trade_id)}, {"_id": 1})
    if existing:
        strategy_col.update_one({"_id": existing["_id"]}, {"$set": doc_fields})
        return str(existing["_id"])

    doc_fields["saved_at"] = now_iso
    doc_fields["position_history"] = [{
        "action": "INITIAL_SAVE",
        "time": now_iso,
        "strike": p.get("strike"),
        "option_type": p.get("option_type"),
        "expiry": p.get("expiry"),
        "entry_price": p.get("entry_price"),
        "lots": p.get("lots"),
        "lot_size": p.get("lot_size"),
    } for p in positions if not p.get("exited")]
    result = strategy_col.insert_one(doc_fields)
    return str(result.inserted_id)
