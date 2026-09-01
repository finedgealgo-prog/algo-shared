"""
live_tick_dispatcher.py
───────────────────────
Ultra-thin broker tick dispatcher for live + fast-forward modes.

Goals
─────
1. Keep the broker WebSocket on_ticks callback extremely light.
2. Give live order execution its own dedicated worker thread.
3. Prevent fast-forward processing from blocking live execution.
4. Run minute-entry work outside the socket callback.

Design
──────
- One spot writer worker (coalesced).
- One live worker   (preserve tick order, no coalescing).
- One fast-forward worker (coalesced to newest pending tick).

Live is never blocked by fast-forward because each mode has its own worker.
"""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Condition, Lock, Thread
import logging
import os
import random
import time

from features.mongo_data import MongoData
from features.runtime_mode_registry import runtime_mode_registry

logger = logging.getLogger(__name__)

# Forward Test's default heartbeat (for trades without an explicit
# MonitoringMode) now lives in monitoring_throttle.MONITORING_INTERVAL_SECONDS
# ("mid_candle" = 30s) — cadence is decided per-trade there, not by a single
# batch-level gate on this worker anymore.

# Debug: prints once per trade_id, the first moment this dispatcher actually
# processes it — lets [STRATEGY ACTIVATED] (activation) be compared against
# [FIRST SEEN] (first tick-driven processing) to measure the real gap.
_first_seen_trade_ids: set[str] = set()

SPOT_TOKEN_BY_UNDERLYING = {
    "NIFTY":      "256265",
    "BANKNIFTY":  "260105",
    "FINNIFTY":   "257801",
    "SENSEX":     "265",
    "MIDCPNIFTY": "288009",
}

# Standardised token key stored in option_chain_index_spot (matches frontend NSE_0x keys)
NSE_TOKEN_BY_UNDERLYING = {
    "NIFTY":      "NSE_01",
    "INDIAVIX":   "NSE_00",
    "SENSEX":     "NSE_02",
    "BANKNIFTY":  "NSE_03",
    "BANKEX":     "NSE_04",
    "FINNIFTY":   "NSE_05",
    "MIDCPNIFTY": "NSE_06",
}


@dataclass
class TickTask:
    trade_date: str
    now_ts: str
    now_minute: str
    listen_time: str
    broker_ltp_map: dict[str, float]
    spot_ticks_received: list[tuple[str, float, str]]


class _WorkerQueue:
    def __init__(self, *, coalesce_pending: bool = False) -> None:
        self._items: deque[TickTask] = deque()
        self._cond = Condition()
        self._coalesce_pending = coalesce_pending

    def put(self, item: TickTask) -> None:
        with self._cond:
            if self._coalesce_pending and self._items:
                self._items.clear()
            self._items.append(item)
            self._cond.notify()

    def get(self) -> TickTask:
        with self._cond:
            while not self._items:
                self._cond.wait()
            return self._items.popleft()


class _SpotWriterQueue:
    def __init__(self) -> None:
        self._items: deque[list[tuple[str, float, str]]] = deque()
        self._cond = Condition()

    def put(self, item: list[tuple[str, float, str]]) -> None:
        if not item:
            return
        with self._cond:
            # Keep only the newest pending spot batch; old pending writes are stale.
            self._items.clear()
            self._items.append(item)
            self._cond.notify()

    def get(self) -> list[tuple[str, float, str]]:
        with self._cond:
            while not self._items:
                self._cond.wait()
            return self._items.popleft()


def _persist_spot_ticks(db: MongoData, spot_ticks_received: list[tuple[str, float, str]], source: str) -> None:
    # Disabled 2026-09-01 per explicit request to stop this per-tick Mongo
    # write (it was the top mongod CPU contributor during market hours).
    # Known readers that lose their data source as a result: alert_checker.py
    # (chart price/trendline alert webhooks, all 4 processes that run it —
    # algo.trade/simulator/scanner/signals), live_entry_monitor.py's DB
    # fallback when the live Kite LTP map misses, leg_range_monitor.py's
    # range-breakout fallback, execution_socket.py's VIX/prev-close lookups,
    # and the historical MTM chart. Re-enable by removing this early return
    # if any of those break.
    return
    if not spot_ticks_received:
        return
    try:
        spot_col = db._db["option_chain_index_spot"]
        for underlying, spot_price, ts in spot_ticks_received:
            ul = str(underlying or "").upper()
            kite_tok = SPOT_TOKEN_BY_UNDERLYING.get(ul, "")
            nse_tok  = NSE_TOKEN_BY_UNDERLYING.get(ul, kite_tok)
            spot_col.update_one(
                {"underlying": ul, "timestamp": ts},
                {"$set": {
                    "underlying":  ul,
                    "timestamp":   ts,
                    "token":       nse_tok,
                    "kite_token":  kite_tok,
                    "close":       float(spot_price),
                    "spot_price":  float(spot_price),  # kept for backward compat
                    "open":        0.0,
                    "high":        0.0,
                    "low":         0.0,
                    "volume":      0,
                    "oi":          0,
                    "source":      source,
                }},
                upsert=True,
            )
    except Exception as exc:
        logger.error("spot write error source=%s: %s", source, exc)



# Bounded worker count for parallel per-trade entry processing. Deliberately
# NOT "one thread per trade" (10,000 users due at the same entry_time would
# mean 10,000 raw threads — ~8MB stack each, GIL contention, way past what
# any connection pool can serve) — this caps concurrent Mongo connections /
# broker order calls to something the pool and downstream systems can absorb,
# while still processing the whole batch in parallel instead of strictly one
# trade after another. Each user's own broker credentials are resolved
# per-trade (get_broker_for_trade), so a big batch does NOT serialize on one
# shared broker session — different users' orders never contend with each
# other on the broker side, only on THIS process's own worker-pool capacity.
# Combined size (with the entry-batch pools in execution_socket.py) is sized
# against MongoData's maxPoolSize (see mongo_data.py, 250) — each thread only
# holds a DB connection for its brief read/write, not for the broker-API-call
# portion of its work, so the worker count can run comfortably above the raw
# pool size without exhausting it in practice.
#
# Split into two pools, not one shared pool, so a burst of fast-forward (or
# crypto, which rides fast-forward/forward-test) batch processing can never
# make a live order wait behind it — live gets its own dedicated worker
# budget that only live trades ever compete for. Tick INGESTION stays a
# single shared broker connection either way (kite_ticker.py/dhan_ticker.py)
# — only this downstream per-trade processing pool is split, so there's no
# second broker subscription/session to hit a rate limit on.
def _read_int_env(name: str, default: int) -> int:
    """Same tiny pattern as shard_config.py's own _read_int_env — kept local
    since this module has no existing dependency on shard_config.py."""
    raw = str(os.getenv(name) or '').strip()
    if not raw:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except ValueError:
        logger.warning('[live_tick_dispatcher] invalid %s=%r, using default %d', name, raw, default)
        return default


# These are CEILINGS, not a fixed thread count that runs all the time —
# ThreadPoolExecutor only spawns a worker thread when there's actual queued
# work and fewer live threads than submitted so far (lazy spawn), up to
# max_workers. A tick with 10 pending legs spawns ~10 threads; a tick with
# 1,00,000 spawns up to this ceiling — costs nothing when idle. This is what
# lets the pool auto-scale with real strategy count without a code change,
# from a handful up to the ceiling. Beyond what ONE process/server can hold
# (real RAM/OS-thread limits — there is no such thing as a literal unlimited
# thread count on one machine), the way to keep scaling is more shards/more
# servers (shard_config.py + algo.trade/deploy/), not raising this further —
# see the plan doc's Phase 2/3 for the horizontal-scale story.
_LIVE_MOMENTUM_BATCH_MAX_WORKERS = _read_int_env('LIVE_MOMENTUM_BATCH_MAX_WORKERS', 3000)
_FF_MOMENTUM_BATCH_MAX_WORKERS = _read_int_env('FF_MOMENTUM_BATCH_MAX_WORKERS', 4000)

# Long-lived, lazily-created pools — reused across every tick instead of
# `with ThreadPoolExecutor(...)` spinning up and tearing down worker threads
# every single tick (live/fast-forward tick every ~250ms-1s, this pass runs
# for ALL running trades on every one of them). Thread creation/teardown is
# a real syscall cost; at continuous tick rates that churn adds up to
# genuine CPU overhead for no benefit, since the same bounded worker count
# is needed every time anyway.
_live_momentum_batch_pool: ThreadPoolExecutor | None = None
_ff_momentum_batch_pool: ThreadPoolExecutor | None = None
_momentum_batch_pool_lock = Lock()


def _get_momentum_batch_pool(activation_mode: str) -> ThreadPoolExecutor:
    """'live' gets its own dedicated pool; 'fast-forward'/'forward-test'
    (NSE and crypto alike — crypto trades run under these two modes, never
    'live') share the other. See the module-level comment above for why."""
    global _live_momentum_batch_pool, _ff_momentum_batch_pool
    if activation_mode == 'live':
        if _live_momentum_batch_pool is None:
            with _momentum_batch_pool_lock:
                if _live_momentum_batch_pool is None:
                    _live_momentum_batch_pool = ThreadPoolExecutor(
                        max_workers=_LIVE_MOMENTUM_BATCH_MAX_WORKERS,
                        thread_name_prefix="momentum_batch_live",
                    )
        return _live_momentum_batch_pool
    if _ff_momentum_batch_pool is None:
        with _momentum_batch_pool_lock:
            if _ff_momentum_batch_pool is None:
                _ff_momentum_batch_pool = ThreadPoolExecutor(
                    max_workers=_FF_MOMENTUM_BATCH_MAX_WORKERS,
                    thread_name_prefix="momentum_batch_ff",
                )
    return _ff_momentum_batch_pool


def _process_one_trade_momentum(
    db: MongoData,
    trade_id: str,
    trade_date: str,
    activation_mode: str,
    now_ts: str,
    chain_col,
    ltp_map: dict,
    spot_map: dict,
    prefetched_trade: dict | None = None,
) -> None:
    """
    One trade's worth of the momentum-pending check — isolated so a single
    trade's exception (bad config, transient DB hiccup, etc.) can't abort
    entry-checking for every other trade in the same batch.

    prefetched_trade: fresh algo_trades doc already fetched by the caller's
    single bulk query for the whole batch (see _run_momentum_for_live_ff) —
    pass None to fall back to this function's own individual find_one (used
    by the single-trade fast path, and automatically whenever a trade was
    missing from the bulk result).
    """
    from features.execution_socket import (
        _process_momentum_pending_feature_legs,
        mark_execute_order_dirty_from_trade,
    )
    if trade_id not in _first_seen_trade_ids:
        _first_seen_trade_ids.add(trade_id)
        print(f"[FIRST SEEN] trade_id={trade_id} activation_mode={activation_mode} "
              f"wall_clock={time.strftime('%H:%M:%S')}", flush=True)
    try:
        trade = prefetched_trade if prefetched_trade is not None else db._db['algo_trades'].find_one({'_id': trade_id})
        if not trade:
            return
        underlying = str(
            (trade.get('config') or {}).get('Ticker')
            or trade.get('ticker') or ''
        ).strip().upper()
        from features.delta_event import is_crypto_underlying
        if is_crypto_underlying(underlying):
            # CRYPTO BUGFIX: db.get_lot_size only knows NSE's lot-size table — a Delta
            # underlying always misses it, falling into the `except` branch below and
            # persisting the NSE fallback (75) as this leg's own lot_size at entry.
            # Every downstream qty=quantity*lot_size read then treats the position as
            # 75x larger than it actually is. A Delta leg's real lot size is always 1 —
            # quantity IS the true traded contract count already (see
            # strategyLegPnl.ts's legQty() / execution_socket.py's identical fix).
            lot_size = 1
        else:
            try:
                lot_size = db.get_lot_size(trade_date, underlying)
            except Exception:
                lot_size = 75

        # Delta Exchange (crypto) trades build their own ltp_map/index_spot_doc here,
        # isolated to this one trade's already-exception-wrapped scope — the ltp_map/
        # spot_map passed in from _run_momentum_for_live_ff is always NSE data
        # (broker_ticker_manager, Dhan/Kite only), which would never contain a Delta
        # symbol's price. This deliberately does NOT touch broker_ticker_manager or
        # _run_momentum_for_live_ff's own NSE-building logic — narrower and lower-risk
        # than making that singleton multi-feed-aware, and sufficient for momentum
        # entries to actually fire for a Delta trade: only this one trade's own
        # processing is affected, every other (NSE) trade in the same batch is
        # completely unchanged.
        from features.delta_event import normalize_crypto_underlying
        delta_underlying = normalize_crypto_underlying(underlying)
        if delta_underlying:
            from features.delta_event import build_momentum_ltp_map, get_spot_price as _delta_spot_price
            ltp_map = build_momentum_ltp_map(delta_underlying)
            index_spot_doc = {}
            delta_spot = _delta_spot_price(delta_underlying)
            if delta_spot > 0:
                index_spot_doc = {
                    'underlying': delta_underlying,
                    'spot_price': delta_spot,
                    'timestamp': now_ts,
                    'source': 'delta_live',
                }
        else:
            # Build index_spot_doc from Kite spot_map for live/FF
            index_spot_doc = {}
            kite_spot = float(spot_map.get(underlying) or 0)
            if kite_spot > 0:
                index_spot_doc = {
                    'underlying': underlying,
                    'spot_price': kite_spot,
                    'timestamp': now_ts,
                    'source': 'kite_live',
                }

        entered_ids = _process_momentum_pending_feature_legs(
            db, trade, chain_col, trade_date, now_ts, lot_size,
            index_spot_doc=index_spot_doc or None,
            ltp_map=ltp_map,
            activation_mode=activation_mode,
        )
        if entered_ids:
            trade = db._db['algo_trades'].find_one({'_id': trade_id}) or trade
            mark_execute_order_dirty_from_trade(trade)
            # print(
                # f'[MOMENTUM ENTERED] trade_id={trade_id} '
                # f'mode={activation_mode} legs={entered_ids}'
            # )
    except Exception as exc:
        logger.error('momentum batch error trade=%s mode=%s: %s', trade_id, activation_mode, exc)


def _run_momentum_for_live_ff(
    db: MongoData,
    trade_date: str,
    activation_mode: str,
    now_ts: str,
    records: list,
) -> None:
    """
    Process momentum-pending legs for ALL running live/fast-forward trades on every tick.
    This runs independently of entry_time so already-running strategies with queued
    momentum legs are also checked.

    Runs the batch across a small worker pool (not strictly one trade after
    another) so that when many users share the same entry_time, they aren't
    queued behind each other's Mongo writes / broker order calls.
    """
    from features.execution_socket import OPTION_CHAIN_COLLECTION

    chain_col = db._db[OPTION_CHAIN_COLLECTION]

    # Build ltp_map and spot_map from Kite ticker once for all trades
    ltp_map: dict = {}
    spot_map: dict = {}
    try:
        from features.broker_gateway import broker_ticker_manager as _tm_run  # type: ignore
        ltp_map = dict(_tm_run.ltp_map or {})
        spot_map = dict(_tm_run.spot_map or {})
    except Exception:
        pass

    # No proactive REST fallback here on purpose — deliberately NOT fetching a
    # quote for every underlying missing from spot_map on every tick
    # regardless of whether anything is about to trigger. spot_map is checked
    # every tick (cheap, in-memory, free) purely to evaluate trigger
    # conditions; a REST call only has a reason to exist the instant a
    # specific trade's condition actually fires and needs a reliable price to
    # act on — done reactively, per-trade, right there, by
    # _process_momentum_pending_feature_legs' own fallback (execution_socket.py)
    # and its async fast-forward twin (async_entry_engine.py) — not proactively
    # here for every trade every second.

    # Split crypto (Delta Exchange) trades out from the rest — the async
    # engine (async_entry_engine.py) has no Delta/crypto handling at all: its
    # index_spot_doc/ltp_map only ever come from Kite/NSE data (spot_map),
    # which never contains a BTCUSD/crypto symbol's price. Routing a crypto
    # trade through it means its pending-entry/momentum/reentry queue can
    # never resolve a real price, so the leg gets queued and then silently
    # stuck forever (SL/Target exit-checks on already-open legs are a
    # separate, unaffected code path — that's why crypto exits kept working
    # while queued entries/reentries never converted). Crypto trades always
    # use the sync path below regardless of the async flag.
    from features.delta_event import is_crypto_underlying
    crypto_trade_ids: list[str] = []
    other_trade_ids: list[str] = []
    for record in (records or []):
        tid = str(record.get('_id') or '').strip()
        if not tid:
            continue
        underlying = str(
            (record.get('config') or {}).get('Ticker') or record.get('ticker') or ''
        ).strip().upper()
        if is_crypto_underlying(underlying):
            crypto_trade_ids.append(tid)
        else:
            other_trade_ids.append(tid)

    # Phase 1 of the async migration (see
    # /home/ashok-innoppl/.claude/plans/golden-dazzling-garden.md) — routes
    # fast-forward only through a dedicated async event loop (motor for DB,
    # asyncio.to_thread for broker/chain I/O) instead of the ThreadPoolExecutor
    # below. live/forward-test are untouched. Default off — flip
    # ASYNC_FAST_FORWARD_ENTRY_ENABLED=true to test.
    if activation_mode == 'fast-forward' and other_trade_ids:
        try:
            from features.async_entry_engine import async_fast_forward_enabled, run_fast_forward_batch
            if async_fast_forward_enabled():
                run_fast_forward_batch(other_trade_ids, trade_date, now_ts, ltp_map, spot_map)
                other_trade_ids = []
        except Exception as exc:
            logger.error('async fast-forward path errored, falling back to sync path: %s', exc)

    trade_ids = crypto_trade_ids + other_trade_ids
    if not trade_ids:
        return

    if len(trade_ids) == 1:
        # Skip the thread-pool overhead for the common single-trade case.
        _process_one_trade_momentum(
            db, trade_ids[0], trade_date, activation_mode, now_ts, chain_col, ltp_map, spot_map,
        )
        return

    pool = _get_momentum_batch_pool(activation_mode)
    # Same fairness fix as execution_socket._execute_backtest_entries: trade_ids
    # inherits creation_ts order from the cache/query it came from, so without
    # this, whichever trades were set up earliest would always land in the
    # pool's first (fastest) round and the most-recently-set-up ones would
    # always land last — every tick, every day. Shuffle so round placement is
    # randomized instead of permanently biased by signup time.
    shuffled_trade_ids = list(trade_ids)
    random.shuffle(shuffled_trade_ids)

    # One bulk re-fetch for the whole batch instead of every worker doing its
    # own find_one for the same trade_id — same optimization/reasoning as
    # execution_socket._execute_backtest_entries's prefetched_trade. Falls
    # back to _process_one_trade_momentum's own per-trade find_one (pass
    # None) if this fails or a trade is missing from the result — one failed
    # bulk read must not cost the whole batch its SL/TP check on this tick.
    prefetched_by_id: dict[str, dict] = {}
    try:
        for doc in db._db['algo_trades'].find({'_id': {'$in': shuffled_trade_ids}}):
            prefetched_by_id[str(doc.get('_id') or '')] = doc
    except Exception as exc:
        logger.debug('[_run_momentum_for_live_ff] bulk prefetch failed, falling back to per-trade reads: %s', exc)
        prefetched_by_id = {}

    futures = [
        pool.submit(
            _process_one_trade_momentum,
            db, trade_id, trade_date, activation_mode, now_ts, chain_col, ltp_map, spot_map,
            prefetched_by_id.get(trade_id),
        )
        for trade_id in shuffled_trade_ids
    ]
    for future in futures:
        future.result()  # re-raise is impossible here — errors are caught inside the helper


# Fast-forward's momentum-pending check otherwise runs on every incoming
# tick (~250ms-1s per the pool comment above) for every running fast-forward
# trade, regardless of how few trades are active — under CPU pressure this is
# the cheapest lever to pull since fast-forward has no real-money urgency
# (unlike 'live'). Gate it to once per _FF_MOMENTUM_THROTTLE_SECONDS; the
# entry-execution check right below it (_execute_backtest_entries) is
# untouched, so entry_time-based entries still fire on time — only the
# momentum-pending-leg re-check on ticks between entries gets coalesced.
_FF_MOMENTUM_THROTTLE_SECONDS = float(os.getenv('FF_MOMENTUM_THROTTLE_SECONDS', '1.0'))
_ff_momentum_last_run_ts = 0.0


def _run_entries_for_mode(
    db: MongoData,
    trade_date: str,
    activation_mode: str,
    listen_time: str,
    now_ts: str,
) -> None:
    from features.execution_socket import (
        _execute_backtest_entries,
        _load_running_trade_records,
        _sync_entered_legs_to_history,
        _validate_trade_leg_storage,
        build_entry_spot_snapshots,
    )

    records = _load_running_trade_records(
        db, trade_date, activation_mode=activation_mode,
    )
    if not records:
        return

    # For live/fast-forward/forward-test: process momentum-pending legs for ALL
    # running trades on every tick — independent of entry_time matching.
    if activation_mode == 'fast-forward':
        global _ff_momentum_last_run_ts
        now_mono = time.monotonic()
        if now_mono - _ff_momentum_last_run_ts >= _FF_MOMENTUM_THROTTLE_SECONDS:
            _ff_momentum_last_run_ts = now_mono
            _run_momentum_for_live_ff(db, trade_date, activation_mode, now_ts, records)
    elif activation_mode in {'live', 'forward-test'}:
        _run_momentum_for_live_ff(db, trade_date, activation_mode, now_ts, records)

    if activation_mode not in {"live", "fast-forward", "forward-test"}:
        build_entry_spot_snapshots(db, records, listen_time, now_ts)
    entries_executed = _execute_backtest_entries(
        db, records, listen_time, now_ts, activation_mode=activation_mode,
    )
    if not entries_executed:
        return

    synced_ids: dict[str, dict] = {}
    for entry in entries_executed:
        if not entry.get("entered"):
            continue
        trade_id = str(entry.get("trade_id") or "").strip()
        if trade_id:
            synced_ids[trade_id] = {"_id": trade_id}
    if not synced_ids:
        return

    _sync_entered_legs_to_history(db, list(synced_ids.values()))
    for trade_id in synced_ids:
        _validate_trade_leg_storage(db, trade_id)


class _LiveTickDispatcher:
    def __init__(self) -> None:
        self._started = False
        self._start_lock = Lock()
        self._spot_queue = _SpotWriterQueue()
        self._live_queue = _WorkerQueue(coalesce_pending=False)
        self._fast_forward_queue = _WorkerQueue(coalesce_pending=True)
        self._forward_test_queue = _WorkerQueue(coalesce_pending=True)

    def ensure_started(self) -> None:
        if self._started:
            return
        with self._start_lock:
            if self._started:
                return
            Thread(target=self._spot_writer_loop, daemon=True, name="spot_tick_writer").start()
            Thread(
                target=self._mode_worker_loop,
                args=("live", self._live_queue, "kite_live"),
                daemon=True,
                name="live_tick_worker",
            ).start()
            Thread(
                target=self._mode_worker_loop,
                args=("fast-forward", self._fast_forward_queue, "kite_live"),
                daemon=True,
                name="fast_forward_tick_worker",
            ).start()
            Thread(
                target=self._mode_worker_loop,
                # No batch-level interval gate anymore — cadence is now decided
                # per-trade inside process_broker_tick via each trade's own
                # execution_config_base.MonitoringMode (see monitoring_throttle.py),
                # so an "on LTP" forward-test trade isn't held hostage by a
                # "Mid Candle"/"on Candle Close" trade sharing the same worker.
                args=("forward-test", self._forward_test_queue, "kite_live"),
                daemon=True,
                name="forward_test_tick_worker",
            ).start()
            self._started = True

    def dispatch_tick(
        self,
        *,
        scope: str,
        trade_date: str,
        now_ts: str,
        now_minute: str,
        listen_time: str,
        broker_ltp_map: dict[str, float],
        spot_ticks_received: list[tuple[str, float, str]],
    ) -> None:
        self.ensure_started()
        task = TickTask(
            trade_date=trade_date,
            now_ts=now_ts,
            now_minute=now_minute,
            listen_time=listen_time,
            broker_ltp_map=dict(broker_ltp_map or {}),
            spot_ticks_received=list(spot_ticks_received or []),
        )
        if task.spot_ticks_received:
            self._spot_queue.put(task.spot_ticks_received)
        # Queues/workers stay shared across scopes (NSE + crypto ticks are
        # already discriminated per-trade further downstream, e.g.
        # _process_one_trade_momentum's is_crypto_underlying checks) — only
        # this gate is scope-aware, so stopping NSE's monitor can never
        # silently stop crypto ticks from being queued, and vice versa.
        _live_active = runtime_mode_registry.has_active_mode("live", scope)
        _ff_active = runtime_mode_registry.has_active_mode("fast-forward", scope)
        _ft_active = runtime_mode_registry.has_active_mode("forward-test", scope)
        if _live_active:
            self._live_queue.put(task)
        if _ff_active:
            self._fast_forward_queue.put(task)
        if _ft_active:
            self._forward_test_queue.put(task)

    def _spot_writer_loop(self) -> None:
        while True:
            spot_ticks = self._spot_queue.get()
            db = MongoData()
            try:
                _persist_spot_ticks(db, spot_ticks, "kite_live")
            finally:
                db.close()

    def _mode_worker_loop(
        self,
        activation_mode: str,
        queue_obj: _WorkerQueue,
        spot_source: str,
        min_interval_seconds: float = 0.0,
    ) -> None:
        from features.kite_event import broker_live_tick

        last_run_at = 0.0
        while True:
            task = queue_obj.get()
            if min_interval_seconds > 0:
                now_monotonic = time.monotonic()
                if now_monotonic - last_run_at < min_interval_seconds:
                    continue
                last_run_at = now_monotonic
                # print(
                    # f'[{activation_mode.upper()} {int(min_interval_seconds)}s CHECK] '
                    # f'tick-driven SL/target/lazy-leg check running '
                    # f'trade_date={task.trade_date} now_ts={task.now_ts}'
                # )
            db = MongoData()
            try:
                broker_live_tick(
                    db,
                    task.trade_date,
                    task.now_ts,
                    task.broker_ltp_map,
                    activation_mode=activation_mode,
                )

                if task.spot_ticks_received:
                    _persist_spot_ticks(db, task.spot_ticks_received, spot_source)
                _run_entries_for_mode(
                    db,
                    task.trade_date,
                    activation_mode,
                    task.listen_time,
                    task.now_ts,
                )
            except Exception as exc:
                logger.error(
                    "mode tick worker error mode=%s ts=%s: %s",
                    activation_mode,
                    task.now_ts,
                    exc,
                )
            finally:
                db.close()


live_tick_dispatcher = _LiveTickDispatcher()
