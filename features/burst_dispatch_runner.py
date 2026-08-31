"""
burst_dispatch_runner.py
──────────────────────────
Deployable per-shard entrypoint for the AlgoTrade Exact-Time Burst Order
Dispatch Architecture. Wires burst_dispatch_engine.py (the generic,
broker-agnostic fire-bucket + chunked-fire engine) to THIS codebase's real
strategy data and real Dhan order placement.

Deployment (this is the "10-12 core" — or, at 1-crore scale, "~112 core" —
answer): run one OS process per shard, each on its own DEDICATED CPU
core/machine (sharing cores across shards reintroduces the contention this
architecture exists to avoid — measured, see burst_dispatch_engine.py's
module docstring):

    SHARD_ID=0 SHARD_COUNT=12 python3 burst_dispatch_runner.py
    SHARD_ID=1 SHARD_COUNT=12 python3 burst_dispatch_runner.py
    ...
    SHARD_ID=11 SHARD_COUNT=12 python3 burst_dispatch_runner.py

Every process, independently, on a fixed cadence:
  1. PRE_RESOLVE_POLL_SECONDS (default 30s) — a lightweight, INDEXED Mongo
     query for strategies whose entry_time falls within the next
     PRE_RESOLVE_WINDOW_SECONDS (default 300s = T-5min). This is NOT a scan
     of all strategies — it is filtered by entry_time range at the DB level
     (see _find_due_strategies' required index). Never runs inside the fire
     path.
  2. Resolves each due strategy's order payload using the SAME pure/DB
     helper functions the existing sync entry path already uses
     (trading_core.resolve_leg_expiry / resolve_leg_strike / get_chain_at_time
     ...; live_order_manager._dhan_broker_kwargs_for_leg /
     _resolve_entry_order_config / _apply_buffer / _round_to_tick) — imported
     and called unchanged, not reimplemented, so pricing/strike/expiry
     behavior cannot drift from the existing runtime. Only the DISPATCH
     mechanism is new.
  3. Inserts the resolved OrderPayload into this shard's FireBucketStore.
  4. BurstDispatchScheduler (burst_dispatch_engine.py) fires each second's
     bucket the instant that wall-clock second arrives, via real
     async_dhan_order.async_place_order calls.
  5. After each fire, a bulk insert_many persists broker_orders — never a
     per-order write inside the fire hot path.

Scope today: 'live' mode, Dhan broker only — mirrors
async_live_order_manager.py's own current scope (the only broker with a
tested async order-placement primitive in this codebase). MPP order type is
explicitly NOT supported by this path yet (MPP pricing needs live market
depth close to fire time, not T-5min-ahead resolution — a strategy using MPP
is skipped with a logged reason, not silently mispriced). Kite/FlatTrade:
add their own async_<broker>_order.py (mirroring async_dhan_order.py) before
routing them here.

Known scaling caveat at very large SHARD_COUNT (called out here rather than
hidden): _find_due_strategies today filters by shard ONLY in-memory
(shard_config.owns_user() after the DB fetch), because algo_trades has no
persisted shard_id field yet. At 10-lakh scale this is fine (each shard's
DB round trip returns a bounded due-soon window, not the whole 10 lakh). At
1-crore scale with 100+ shards, add a persisted, indexed shard_id field
(updated on SHARD_COUNT change) so each shard's own Mongo query only ever
returns ITS OWN rows — otherwise every shard re-fetches the same due-soon
batch and discards >99% of it, which is wasted DB load, not a dispatch-speed
problem (the fire path itself is unaffected either way).

Gated behind BURST_DISPATCH_ENABLED (default OFF) — same convention as
ASYNC_LIVE_ENTRY_ENABLED / ASYNC_FAST_FORWARD_ENTRY_ENABLED elsewhere in
this codebase. NOT wired into FastAPI startup — start this as its own
process/container per shard, only after verifying against a paper-mode
Dhan account (same posture async_live_order_manager.py documents for its
own not-yet-activated path).
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timedelta, timezone

from features.mongo_data import MongoData
from features.shard_config import SHARD_COUNT, SHARD_ID
from features.burst_dispatch_engine import (
    BurstDispatchScheduler,
    FireBucketStore,
    OrderPayload,
    build_fire_bucket,
    partitioned_real_sender,
)

log = logging.getLogger(__name__)

PRE_RESOLVE_WINDOW_SECONDS = int(os.getenv("BURST_PRE_RESOLVE_WINDOW_SECONDS", "300"))   # T-5min
PRE_RESOLVE_POLL_SECONDS = int(os.getenv("BURST_PRE_RESOLVE_POLL_SECONDS", "30"))
BROKER_ORDERS_COL = "broker_orders"

# Per-broker early-dispatch offset (see the architecture doc's Execution-Time
# Definition — strategy_time vs planned_dispatch_at). Negative = fire before
# the user's literal minute boundary, to land inside the broker's history for
# that second instead of slipping to the next one.
DISPATCH_OFFSET_MS: dict[str, int] = {
    "dhan": int(os.getenv("BURST_DHAN_OFFSET_MS", "-250")),
    "kite": int(os.getenv("BURST_KITE_OFFSET_MS", "-200")),
}


def _env_flag_enabled(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, "")).strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def burst_dispatch_enabled() -> bool:
    return _env_flag_enabled("BURST_DISPATCH_ENABLED", default=False)


def _now_ist_ts() -> str:
    return (
        datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=5, minutes=30)
    ).strftime("%Y-%m-%dT%H:%M:%S")


def _planned_dispatch_second(strategy_time_hhmm: str, broker: str) -> str:
    offset_ms = DISPATCH_OFFSET_MS.get(broker, 0)
    base = datetime.strptime(strategy_time_hhmm[:5], "%H:%M")
    shifted = base + timedelta(milliseconds=offset_ms)
    return shifted.strftime("%H:%M:%S")


# ─── Resolver — reuses the SAME pure/DB helpers the sync entry path uses ────

def resolve_dhan_entry_payload(db: MongoData, raw: dict) -> "OrderPayload | None":
    """
    raw = {'trade': <algo_trades doc>, 'leg': <leg dict>, 'leg_cfg': <leg config dict>,
           'user_id': <str, for shard ownership check>}
    """
    from features.trading_core import (
        resolve_leg_expiry, resolve_leg_strike, get_spot_at_time,
        get_chain_at_time, normalize_chain_fields, resolve_chain_price,
        safe_int, is_sell,
    )
    from features.live_order_manager import (
        _dhan_broker_kwargs_for_leg, _resolve_entry_order_config,
        _apply_buffer, _round_to_tick, _expected_leg_option_type,
    )

    trade = raw["trade"]
    leg = raw["leg"]
    leg_cfg = raw["leg_cfg"]
    trade_id = str(trade.get("_id") or "")
    leg_id = str(leg.get("id") or "")
    now_ts = _now_ist_ts()

    underlying = str((trade.get("config") or {}).get("Ticker") or trade.get("ticker") or "").strip().upper()
    if not underlying:
        return None

    option_type = _expected_leg_option_type(leg, leg_cfg) or "CE"

    expiry = resolve_leg_expiry(db, leg_cfg, underlying, now_ts)
    if not expiry:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=expiry_missing", trade_id, leg_id)
        return None

    spot = get_spot_at_time(db, underlying, now_ts)
    if not spot:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=spot_missing", trade_id, leg_id)
        return None

    strike = resolve_leg_strike(db, leg_cfg, underlying, expiry, option_type, spot, now_ts)
    if not strike:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=strike_missing", trade_id, leg_id)
        return None

    chain_doc = normalize_chain_fields(
        get_chain_at_time(db, underlying, expiry, strike, option_type, now_ts) or {}
    )
    ltp = resolve_chain_price(chain_doc)
    if not ltp:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=chain_price_missing", trade_id, leg_id)
        return None
    symbol = str(chain_doc.get("symbol") or "")
    exchange = str(chain_doc.get("exchange") or "NFO")

    broker_kwargs = _dhan_broker_kwargs_for_leg(db, trade, expiry, strike, option_type)
    security_id = str(broker_kwargs.get("security_id") or "")
    exchange_segment = str(broker_kwargs.get("exchange_segment") or "")
    if not security_id:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=security_id_not_resolved", trade_id, leg_id)
        return None

    broker_doc_id = str(trade.get("broker") or "").strip()
    if not broker_doc_id:
        return None
    from bson import ObjectId
    broker_doc = db._db["broker_configuration"].find_one(
        {"_id": ObjectId(broker_doc_id)},
        {"access_token": 1, "user_id": 1, "broker_user_id": 1},
    ) or {}
    access_token = str(broker_doc.get("access_token") or "").strip()
    client_id = str(broker_doc.get("broker_user_id") or broker_doc.get("user_id") or "").strip()
    if not access_token or not client_id:
        log.debug("[burst_dispatch] skip trade=%s leg=%s reason=dhan_credentials_missing", trade_id, leg_id)
        return None

    cfg = _resolve_entry_order_config(leg_cfg)
    if "mpp" in str(cfg.get("order_type") or "").lower():
        # MPP needs live market depth close to fire time — resolving it
        # T-5min ahead would price off stale depth. Not supported by this
        # path yet (see module docstring). Real fix: a T-0 in-memory depth
        # refresh hook (broker_ticker_manager depth cache, zero I/O) before
        # walking depth — future work, not silently mispriced here.
        log.info("[burst_dispatch] skip trade=%s leg=%s reason=mpp_not_supported_yet", trade_id, leg_id)
        return None

    is_sell_pos = is_sell(str(leg.get("position") or leg_cfg.get("Position") or ""))
    txn_type = "SELL" if is_sell_pos else "BUY"
    is_buy_order = not is_sell_pos
    qty = safe_int(leg_cfg.get("Quantity") or leg.get("quantity") or 1) * safe_int(leg_cfg.get("LotSize") or 1)

    limit_price = 0.0
    trigger_price = 0.0
    order_type = str(cfg.get("order_type") or "MARKET").upper()
    dhan_order_type = order_type
    if order_type == "LIMIT":
        if cfg["trigger_buffer"] > 0:
            trigger_price = _apply_buffer(ltp, cfg["trigger_buffer"], cfg["buffer_type"], is_buy_order)
            limit_price = _apply_buffer(trigger_price, cfg["limit_buffer"], cfg["buffer_type"], is_buy_order)
            dhan_order_type = "SL"
        else:
            limit_price = _apply_buffer(ltp, cfg["limit_buffer"], cfg["buffer_type"], is_buy_order)
            dhan_order_type = "LIMIT"
    if limit_price > 0:
        limit_price = _round_to_tick(limit_price, round_up=is_buy_order)
    if trigger_price > 0:
        trigger_price = _round_to_tick(trigger_price, round_up=is_buy_order)

    strategy_time_hhmm = str(trade.get("entry_time") or "")[11:16] or str(trade.get("entry_time") or "")[:5]
    planned_dispatch_at = _planned_dispatch_second(strategy_time_hhmm, "dhan")

    return OrderPayload(
        trade_id=trade_id,
        leg_id=leg_id,
        user_id=str(raw.get("user_id") or trade.get("user_id") or trade_id),
        broker="dhan",
        strategy_time=f"{strategy_time_hhmm}:00.000",
        planned_dispatch_at=planned_dispatch_at,
        credentials={"client_id": client_id, "access_token": access_token},
        request={
            "security_id": security_id,
            "exchange_segment": exchange_segment or "NSE_FNO",
            "transaction_type": txn_type,
            "quantity": int(qty),
            "order_type": dhan_order_type,
            "product": "MIS",
            "price": limit_price,
            "trigger_price": trigger_price,
        },
    )


# ─── Periodic pre-resolve — finds due strategies, never scans all of them ───

def _find_due_strategies(db: MongoData, now_ts: str) -> list[dict]:
    """
    Bounded, indexed query — strategies with entry_time inside the next
    PRE_RESOLVE_WINDOW_SECONDS window ONLY. REQUIRES this index (create once,
    not created automatically by this module — a schema/ops change, not a
    runtime one):

        db.algo_trades.createIndex(
            {"activation_mode": 1, "status": 1, "entry_time": 1}
        )

    Without it this becomes a collection scan at scale — exactly the
    anti-pattern this whole architecture exists to remove.
    """
    now_hhmm = now_ts[11:16]
    window_end_dt = datetime.strptime(now_hhmm, "%H:%M") + timedelta(seconds=PRE_RESOLVE_WINDOW_SECONDS)
    window_end_hhmm = window_end_dt.strftime("%H:%M")
    query = {
        "trade_status": 1,
        "activation_mode": "live",
        "status": "StrategyStatus.Live_Running",
        "entry_time": {"$gte": now_hhmm, "$lte": window_end_hhmm},
    }
    return list(db._db["algo_trades"].find(query))


def _leg_raw_records(trade: dict) -> list[dict]:
    from features.trading_core import resolve_trade_leg_configs, resolve_leg_cfg, get_pending_legs

    all_cfgs = resolve_trade_leg_configs(trade)
    out: list[dict] = []
    for leg_index, leg in get_pending_legs(trade):
        leg_id = str(leg.get("id") or "")
        leg_cfg = resolve_leg_cfg(leg_id, leg, all_cfgs)
        out.append({
            "trade": trade, "leg": leg, "leg_cfg": leg_cfg,
            "user_id": str(trade.get("user_id") or trade.get("_id") or ""),
        })
    return out


class _ResolvedTracker:
    """(trade_id, leg_id) pairs already inserted into the fire bucket this
    run — pre-resolve polling must not re-resolve (and double-insert) the
    same leg on every 30s tick while it waits for its fire second."""

    def __init__(self) -> None:
        self._seen: set[tuple] = set()

    def mark_and_check(self, trade_id: str, leg_id: str) -> bool:
        """Returns True if this is a NEW pair (caller should resolve it)."""
        key = (trade_id, leg_id)
        if key in self._seen:
            return False
        self._seen.add(key)
        return True


def _pre_resolve_tick(db: MongoData, store: FireBucketStore, tracker: _ResolvedTracker) -> None:
    now_ts = _now_ist_ts()
    due_trades = _find_due_strategies(db, now_ts)
    if not due_trades:
        return

    raw_records: list[dict] = []
    for trade in due_trades:
        trade_id = str(trade.get("_id") or "")
        broker_id = str(trade.get("broker") or "")
        for rec in _leg_raw_records(trade):
            leg_id = str(rec["leg"].get("id") or "")
            if not tracker.mark_and_check(trade_id, leg_id):
                continue
            raw_records.append(rec)

    if not raw_records:
        return

    resolved, skipped, not_owned = build_fire_bucket(store, raw_records, resolve_dhan_entry_payload)
    log.info(
        "[burst_dispatch] pre-resolve tick: due_trades=%d resolved=%d skipped=%d not_owned=%d shard_id=%d",
        len(due_trades), resolved, skipped, not_owned, SHARD_ID,
    )


# ─── Post-fire batch persistence — bulk, off the fire hot path ─────────────

def _batch_persist_fired(db: MongoData, second: str, fired: list[OrderPayload]) -> None:
    docs = []
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for p in fired:
        req = p.request or {}
        docs.append({
            "order_id": p.order_id,
            "trade_id": p.trade_id,
            "leg_id": p.leg_id,
            "order_side": "entry",
            "symbol": req.get("security_id", ""),
            "exchange": req.get("exchange_segment", ""),
            "transaction_type": req.get("transaction_type", ""),
            "quantity": int(req.get("quantity") or 0),
            "order_type": req.get("order_type", ""),
            "price": float(req.get("price") or 0),
            "trigger_price": float(req.get("trigger_price") or 0),
            "product": req.get("product", ""),
            "status": "OPEN" if p.status == "acked" else "FAILED",
            "rejection_reason": p.error,
            "placed_at": now_iso,
            "strategy_time": p.strategy_time,
            "planned_dispatch_at": p.planned_dispatch_at,
            "request_sent_at": datetime.fromtimestamp(p.actual_sent_at).strftime("%Y-%m-%dT%H:%M:%S.%f") if p.actual_sent_at else "",
            "broker_ack_at": datetime.fromtimestamp(p.broker_ack_at).strftime("%Y-%m-%dT%H:%M:%S.%f") if p.broker_ack_at else "",
            "dispatch_offset_ms": DISPATCH_OFFSET_MS.get(p.broker, 0),
        })
    if not docs:
        return
    try:
        db._db[BROKER_ORDERS_COL].insert_many(docs, ordered=False)
    except Exception as exc:
        log.error("[burst_dispatch] batch persist failed second=%s count=%d: %s", second, len(docs), exc)

    # NOTE — deliberately out of scope for this pass: syncing entered legs
    # back into algo_trades.legs[] / algo_trade_positions_history (the
    # bookkeeping execution_socket._sync_entered_legs_to_history already
    # does for the sync path) needs the same bulk-write treatment before
    # this can fully replace live_entry_monitor.py as the entry hot path.
    # broker_orders above is the real, auditable order record; the
    # trade-state sync is the next piece to build, not silently done here.


# ─── Entrypoint ──────────────────────────────────────────────────────────

def run_shard() -> None:
    if not burst_dispatch_enabled():
        log.warning(
            "[burst_dispatch] BURST_DISPATCH_ENABLED is not set — exiting. "
            "Verify against a paper-mode Dhan account before enabling."
        )
        return

    db = MongoData()
    store = FireBucketStore()
    tracker = _ResolvedTracker()

    def on_fired(second: str, fired: list[OrderPayload]) -> None:
        _batch_persist_fired(db, second, fired)

    scheduler = BurstDispatchScheduler(store, sender=partitioned_real_sender, on_fired=on_fired)
    scheduler.start()

    log.info(
        "[burst_dispatch] shard started shard_id=%d shard_count=%d "
        "pre_resolve_window=%ds poll_interval=%ds",
        SHARD_ID, SHARD_COUNT, PRE_RESOLVE_WINDOW_SECONDS, PRE_RESOLVE_POLL_SECONDS,
    )

    while True:
        try:
            _pre_resolve_tick(db, store, tracker)
        except Exception as exc:
            log.error("[burst_dispatch] pre-resolve tick error: %s", exc)
        time.sleep(PRE_RESOLVE_POLL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_shard()
