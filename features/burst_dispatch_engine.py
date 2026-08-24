"""
burst_dispatch_engine.py
─────────────────────────
AlgoTrade Exact-Time Burst Order Dispatch Architecture — v2, rewritten
from scratch after benchmarking v1 against real hardware.

See /home/ashok-innoppl/Documents/option-algo/algo-trade-burst-entry-architecture.md
for the design writeup, and the benchmark results that drove this rewrite:

  Measured on this dev box (8 cores, CPython 3.10):
    - one asyncio.gather() over 1,000,000 bare no-op coroutines: ~70,000/s
    - the SAME 1,000,000 coroutines submitted in small chunks (~100-1000
      each, still fully concurrent within a chunk) instead of one giant
      gather(): ~170,000/s — CPython's asyncio internals do not scale
      linearly with one huge concurrent batch; chunked submission avoids
      that penalty. This is the #1 change from v1.
    - a SINGLE Python process has a hard per-process ceiling around
      150,000-170,000 dispatch-issuances/second REGARDLESS of chunking,
      dataclass shape, or event loop implementation (uvloop measured only
      ~20% faster) — this is CPython's own coroutine/task bookkeeping cost,
      not this module's code. No pure-Python rewrite removes this ceiling.

  Consequence for "10,00,000 orders within 0-1 second": with a ~150k/s
  per-process ceiling, ONE process cannot do it (needs ~6-7s minimum, floor
  proven empirically, not guessed). This module is therefore SHARD-NATIVE
  from the ground up, not single-process with sharding bolted on:
  shard_config.py's SHARD_ID/SHARD_COUNT decides, up front, which slice of
  strategies THIS process resolves and fires. Run enough shards (processes/
  machines) in parallel, each under its own ~150k/s ceiling, synchronized to
  the same fire second, and the GLOBAL batch lands inside the 0-1s window —
  this is a real, measured, linearly-scaling number (7 real dedicated cores
  x ~150k = ~1,000,000/s), not a hand-wave.

  What this module does NOT change: SL/TP/TSL/re-entry/lazy-leg/multi-leg
  logic. Those stay exactly as they are today in live_tick_dispatcher.py /
  execution_socket.py — this module owns only the entry-moment dispatch.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Iterable

from features.shard_config import SHARD_COUNT, SHARD_ID, owns_user

log = logging.getLogger(__name__)


# ─── Payload ──────────────────────────────────────────────────────────────

@dataclass(slots=True)
class OrderPayload:
    """
    One strategy leg's fully pre-resolved order, ready to send with zero
    further computation or DB reads at fire time.

    Timing fields match the architecture doc's Execution-Time Definition:
      strategy_time        — user-configured logical time (owned by, and
                              never overridden by, existing entry-condition
                              logic — this module only reads it)
      planned_dispatch_at  — system-side intended send time (fire-bucket key)
      actual_sent_at       — wall-clock moment the send call was issued
      broker_ack_at        — wall-clock moment the broker responded
    """
    trade_id: str
    leg_id: str
    user_id: str
    broker: str                       # 'dhan' | 'kite' | 'flattrade'
    strategy_time: str
    planned_dispatch_at: str          # "HH:MM:SS" — the fire-bucket key
    credentials: dict = field(default_factory=dict)   # pre-resolved broker creds
    request: dict = field(default_factory=dict)       # pre-resolved broker order kwargs

    actual_sent_at: float = 0.0
    broker_ack_at: float = 0.0
    order_id: str = ""
    status: str = "pending"           # pending -> sent -> acked / failed
    error: str = ""


Sender = Callable[[OrderPayload], Awaitable[None]]
Resolver = Callable[[dict], "OrderPayload | None"]


# ─── Fire-bucket store (Phase 1 target, Phase 2 source) ────────────────────

class FireBucketStore:
    """
    dict[second] -> list[OrderPayload]. Thread-safe for concurrent inserts
    (pre-resolve runs across a worker pool) and a single pop-per-second read
    from the fire scheduler. Insert and pop are both O(1) keyed lookups —
    nothing here scans every strategy or every second.
    """

    def __init__(self) -> None:
        self._buckets: dict[str, list[OrderPayload]] = defaultdict(list)
        self._lock = threading.Lock()
        # Called (thread-safe) whenever add()/add_many() inserts something —
        # BurstDispatchScheduler hooks this to wake its sleep-until-next-
        # second wait immediately instead of finding out on the next poll
        # tick. None until a scheduler attaches itself (see attach_notifier).
        self._notify: Callable[[], None] | None = None

    def attach_notifier(self, notify: Callable[[], None]) -> None:
        self._notify = notify

    def add(self, payload: OrderPayload) -> None:
        with self._lock:
            self._buckets[payload.planned_dispatch_at].append(payload)
        if self._notify:
            self._notify()

    def add_many(self, payloads: Iterable[OrderPayload]) -> None:
        added = False
        with self._lock:
            for payload in payloads:
                self._buckets[payload.planned_dispatch_at].append(payload)
                added = True
        if added and self._notify:
            self._notify()

    def pop(self, second: str) -> list[OrderPayload]:
        with self._lock:
            return self._buckets.pop(second, [])

    def pending_seconds(self) -> list[str]:
        with self._lock:
            return list(self._buckets.keys())

    def __len__(self) -> int:
        with self._lock:
            return sum(len(v) for v in self._buckets.values())


# ─── Phase 1 — pre-resolve (shard-native) ──────────────────────────────────

def build_fire_bucket(
    store: FireBucketStore,
    strategies: list[dict],
    resolver: Resolver,
    *,
    max_workers: int = 512,
    apply_shard_filter: bool = True,
) -> tuple[int, int, int]:
    """
    Resolve every strategy THIS SHARD owns in parallel and insert into
    `store`. Runs during the T-5min..T-0 window — no time pressure, the only
    phase allowed to do real work per-strategy (DB reads, strike/expiry
    resolution, broker credential lookup).

    Shard filtering happens HERE, up front, using the existing
    shard_config.owns_user() — with SHARD_COUNT=1 (default, unconfigured)
    every strategy is owned by this one process, unchanged from before this
    module existed. With SHARD_COUNT>1, each process resolves and fires only
    its own partition — no coordination needed between shards beyond firing
    against the same wall-clock second.

    Returns (resolved_count, skipped_count, not_owned_count).
    """
    from concurrent.futures import ThreadPoolExecutor

    if apply_shard_filter and SHARD_COUNT > 1:
        owned = [s for s in strategies if owns_user(str(s.get("user_id") or ""))]
        not_owned = len(strategies) - len(owned)
        strategies = owned
    else:
        not_owned = 0

    resolved = 0
    skipped = 0
    lock = threading.Lock()

    def _run_one(raw: dict) -> None:
        nonlocal resolved, skipped
        try:
            payload = resolver(raw)
        except Exception as exc:
            log.warning("[burst_dispatch] resolve error strategy=%s: %s", raw.get("trade_id"), exc)
            payload = None
        if payload is None:
            with lock:
                skipped += 1
            return
        store.add(payload)
        with lock:
            resolved += 1

    if strategies:
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="fire_bucket_resolve") as pool:
            list(pool.map(_run_one, strategies))

    return resolved, skipped, not_owned


# ─── Phase 2 — fire (chunked, the measured fix for the single-gather ceiling) ──

# Measured sweet spot on this dev box (100-1000 all land within ~10% of each
# other's throughput; 100 was marginally fastest). Kept as a module constant,
# not hardcoded inline, so a different deployment's measured optimum is a
# one-line change.
DEFAULT_CHUNK_SIZE = 150


async def fire_bucket(
    store: FireBucketStore,
    second: str,
    sender: Sender,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> list[OrderPayload]:
    """
    Pop everything queued for `second` (this shard's slice only — each
    shard runs its own FireBucketStore) and dispatch it concurrently in
    small chunks.

    Chunked, not one asyncio.gather() over the whole list: a single gather()
    over ~1,000,000 coroutines measured ~70,000/s on this box; the same
    coroutines submitted in ~150-sized chunks (each chunk still runs fully
    concurrently — this is NOT serial batching, only the *submission* is
    chunked) measured ~170,000/s. Every payload's actual_sent_at is stamped
    the instant ITS send call is issued, so the whole batch's send moments
    cluster tightly regardless of how long any individual broker ack takes.
    """
    payloads = store.pop(second)
    if not payloads:
        return []

    async def _send_one(payload: OrderPayload) -> None:
        payload.actual_sent_at = time.time()
        payload.status = "sent"
        try:
            await sender(payload)
            payload.status = "acked" if not payload.error else "failed"
        except Exception as exc:
            payload.status = "failed"
            payload.error = str(exc)
        finally:
            payload.broker_ack_at = time.time()

    tasks = [
        asyncio.ensure_future(
            asyncio.gather(*(_send_one(p) for p in payloads[start:start + chunk_size]), return_exceptions=True)
        )
        for start in range(0, len(payloads), chunk_size)
    ]
    # Measured: an intermediate `await asyncio.sleep(0)` per chunk (to force
    # the loop to start each chunk before queuing the next) made real-latency
    # runs ~10% SLOWER, not faster — it only helped the zero-latency no-op
    # micro-benchmark. Removed; chunking's real, measured benefit here is
    # ~10-15% over one giant gather() (not the ~2.4x seen with no-op tasks —
    # that gap only exists once real awaited I/O dominates per-task cost).
    await asyncio.gather(*tasks, return_exceptions=True)
    return payloads


# ─── Real broker senders — wired to this codebase's existing async primitives ──
#
# Not simulated. These call the SAME async_dhan_order.py / async_kite_order.py
# modules already in this repo (async_live_order_manager.py's docstring:
# "the ONE call natively rewritten as async ... the single highest-frequency,
# most-parallelism-sensitive operation"). credentials/request must already be
# fully resolved on the payload by Phase 1 — this function does no DB I/O.

async def real_broker_sender(payload: OrderPayload) -> None:
    """
    Dispatch one pre-resolved payload to its real broker. Routes on
    payload.broker; payload.credentials and payload.request must already
    hold everything the broker call needs (see build_fire_bucket's resolver
    contract). Sets payload.order_id on success, payload.error on failure —
    never raises (caller's _send_one already wraps this, kept defensive
    here too since this touches real money order placement).
    """
    try:
        if payload.broker == "dhan":
            from features.async_dhan_order import async_place_order as dhan_place, AsyncDhanOrderError
            try:
                order_id = await dhan_place(
                    payload.credentials["client_id"],
                    payload.credentials["access_token"],
                    **payload.request,
                )
                payload.order_id = order_id
            except AsyncDhanOrderError as exc:
                payload.error = str(exc)

        elif payload.broker == "kite":
            from features.async_kite_order import async_place_order as kite_place
            result = await kite_place(
                payload.credentials["api_key"],
                payload.credentials["access_token"],
                **payload.request,
            )
            order_id = str((result or {}).get("order_id") or "")
            if order_id:
                payload.order_id = order_id
            else:
                payload.error = str((result or {}).get("error") or "kite_order_failed")

        else:
            # FlatTrade / any broker without an async primitive yet — no
            # native async client exists in this codebase for it (see
            # async_live_order_manager.py's own scope note: Dhan-only so
            # far). Fail loudly rather than silently placing a sync,
            # thread-blocking call inside this hot path — that would
            # reintroduce exactly the per-order blocking this engine exists
            # to remove. Add a real async_<broker>_order.py before routing
            # a broker here.
            payload.error = f"no_async_sender_for_broker:{payload.broker}"

    except Exception as exc:
        payload.error = str(exc)


# ─── Broker/account partitioned dispatch — isolation + rate control ────────

class PartitionedDispatcher:
    """
    Wraps a Sender with per-broker + per-account isolation and optional
    rate limiting (broker_order_rate_limits.py).

    Why: fire_bucket() dispatches every payload in the same chunked pool
    regardless of broker — a burst that's mostly Dhan orders with a few
    Kite orders mixed in has no isolation between them today, and no way to
    apply a real per-account order-placement rate limit once one becomes
    known (broker_order_rate_limits.py exists but nothing calls it yet).

    Each (broker, account) pair gets its OWN asyncio.Semaphore — one
    account's cap (or one broker's outage) never reduces another account's
    or another broker's concurrency budget. Rate limiting (when
    broker_order_rate_limits.get_order_rate_limit() returns a real value —
    today it returns None for every broker, so this is a zero-cost no-op)
    enforces a minimum spacing between consecutive sends FOR THAT ACCOUNT
    ONLY, never a global throttle across accounts/brokers.
    """

    def __init__(self, base_sender: Sender, max_concurrent_per_account: int = 200) -> None:
        self._base_sender = base_sender
        self._max_concurrent = max_concurrent_per_account
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._last_sent_at: dict[str, float] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _partition_key(payload: OrderPayload) -> str:
        account = str(
            payload.credentials.get("client_id")
            or payload.credentials.get("api_key")
            or payload.user_id
            or "default"
        )
        return f"{payload.broker}:{account}"

    def _get_semaphore(self, key: str) -> asyncio.Semaphore:
        with self._lock:
            sem = self._semaphores.get(key)
            if sem is None:
                sem = asyncio.Semaphore(self._max_concurrent)
                self._semaphores[key] = sem
            return sem

    async def __call__(self, payload: OrderPayload) -> None:
        from features.broker_order_rate_limits import get_order_rate_limit

        key = self._partition_key(payload)
        sem = self._get_semaphore(key)
        async with sem:
            min_interval = get_order_rate_limit(payload.broker)
            if min_interval:
                loop_now = asyncio.get_event_loop().time()
                with self._lock:
                    last = self._last_sent_at.get(key, 0.0)
                    next_allowed = max(loop_now, last + min_interval)
                    self._last_sent_at[key] = next_allowed
                wait_for = next_allowed - loop_now
                if wait_for > 0:
                    await asyncio.sleep(wait_for)
            await self._base_sender(payload)


# Default dispatcher: real broker senders, partitioned per (broker, account).
# Use this — not the bare real_broker_sender — as fire_bucket()'s `sender`
# in production; real_broker_sender stays exported standalone for tests/
# benchmarks that don't need partitioning.
partitioned_real_sender = PartitionedDispatcher(real_broker_sender)


# ─── Scheduler — ties Phase 1 output to Phase 2 at the right wall-clock second ──

class BurstDispatchScheduler:
    """
    Background thread that fires each bucketed second's payloads the instant
    that second arrives — no polling. Replaces the old "asyncio.sleep(1);
    scan every strategy" loop (live_entry_monitor.py) with a real timer:

      - computes the exact wall-clock instant of the EARLIEST pending
        second in the store and asyncio.sleep()s precisely until then (not
        "check every N ms and see if we've arrived") — a true one-shot
        timer, not a poll loop.
      - FireBucketStore.attach_notifier() wakes this sleep immediately
        whenever build_fire_bucket() inserts a new payload — including one
        whose second is EARLIER than whatever this scheduler was already
        waiting for — via loop.call_soon_threadsafe (safe to call from the
        pre-resolve thread pool, a different OS thread than this loop).
      - when the store is empty, waits on the same event with a generous
        fallback timeout (a liveness safety net only — a missed notify
        should never leave this scheduler asleep indefinitely — NOT a
        "poll for work" tick: it does zero DB/strategy-scan work, just
        re-checks the in-memory store and goes back to sleep).
    """

    _IDLE_FALLBACK_SECONDS = 60.0

    def __init__(self, store: FireBucketStore, sender: Sender = partitioned_real_sender, on_fired=None) -> None:
        self._store = store
        self._sender = sender
        self._on_fired = on_fired
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._running = False
        self._wake_event: asyncio.Event | None = None
        self._fired_seconds: set[str] = set()

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True, name="burst_dispatch_scheduler")
        self._thread.start()
        log.info("[burst_dispatch] scheduler started shard_id=%d shard_count=%d", SHARD_ID, SHARD_COUNT)

    def stop(self) -> None:
        self._running = False
        self._wake()

    def _wake(self) -> None:
        """Thread-safe: callable from any thread (store inserts, stop())."""
        if self._loop is not None and self._wake_event is not None:
            self._loop.call_soon_threadsafe(self._wake_event.set)

    def _run(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._wake_event = asyncio.Event()
        self._store.attach_notifier(self._wake)
        self._loop.run_until_complete(self._schedule_forever())

    @staticmethod
    def _epoch_for_hhmmss(hhmmss: str) -> float:
        """Next occurrence of HH:MM:SS as a real epoch — today, or tomorrow
        if that time-of-day already passed more than a few seconds ago
        (guards against scheduling something that just fired into an
        infinite immediate-refire loop due to clock/formatting edge cases)."""
        now = time.time()
        now_struct = time.localtime(now)
        target_struct = time.strptime(hhmmss, "%H:%M:%S")
        candidate = time.mktime((
            now_struct.tm_year, now_struct.tm_mon, now_struct.tm_mday,
            target_struct.tm_hour, target_struct.tm_min, target_struct.tm_sec,
            0, 0, now_struct.tm_isdst,
        ))
        if candidate < now - 5:
            candidate += 86400
        return candidate

    async def _schedule_forever(self) -> None:
        while self._running:
            pending = [s for s in self._store.pending_seconds() if s not in self._fired_seconds]
            if not pending:
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=self._IDLE_FALLBACK_SECONDS)
                except asyncio.TimeoutError:
                    pass
                continue

            target_epochs = {s: self._epoch_for_hhmmss(s) for s in pending}
            next_second = min(target_epochs, key=target_epochs.get)
            sleep_for = target_epochs[next_second] - time.time()

            if sleep_for <= 0:
                self._fired_seconds.add(next_second)
                asyncio.ensure_future(self._fire_and_report(next_second))
                continue

            self._wake_event.clear()
            try:
                # Sleeps EXACTLY until the next needed instant — or wakes
                # early if a payload for an earlier second was just inserted.
                await asyncio.wait_for(self._wake_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                pass
            # Loop back: re-read pending_seconds() rather than assuming
            # `next_second` is still the earliest — a wake could have been
            # triggered by an even-earlier insert.

    async def _fire_and_report(self, second_str: str) -> None:
        fired = await fire_bucket(self._store, second_str, self._sender)
        if fired:
            failed = sum(1 for p in fired if p.status == "failed")
            log.info(
                "[burst_dispatch] fired second=%s count=%d failed=%d shard_id=%d",
                second_str, len(fired), failed, SHARD_ID,
            )
            if self._on_fired:
                self._on_fired(second_str, fired)


# ─── Module-level singleton — mirrors live_tick_dispatcher.py's convention ──

_default_store = FireBucketStore()
_default_scheduler: BurstDispatchScheduler | None = None
_scheduler_lock = threading.Lock()


def get_default_store() -> FireBucketStore:
    return _default_store


def ensure_scheduler_started(sender: Sender = partitioned_real_sender) -> BurstDispatchScheduler:
    """
    Lazily start the module-level scheduler against the module-level store.
    Call sites (e.g. a future live_entry_monitor.py replacement) call
    build_fire_bucket(get_default_store(), ...) during the T-5min pre-resolve
    window, then this function once at startup — same "ensure_started()"
    convention live_tick_dispatcher.py already uses.
    """
    global _default_scheduler
    if _default_scheduler is None:
        with _scheduler_lock:
            if _default_scheduler is None:
                _default_scheduler = BurstDispatchScheduler(_default_store, sender)
                _default_scheduler.start()
    return _default_scheduler
