"""
db_change_watcher.py
────────────────────
MongoDB change watcher for the three trading collections.

Monitors:
  • algo_trades
  • algo_trade_positions_history
  • algo_leg_feature_status

When any document in these collections is inserted, updated, replaced, or
deleted, the watcher identifies which user_id owns that trade (via a cached
trade_id → user_id map built from today's active algo_trades rows) and calls
mark_execute_order_dirty so the next execute-orders WebSocket flush sends
fresh state to that user.

Covers ALL event types automatically:
  SL hit · momentum trigger · target hit · trail SL moved ·
  overall SL · reentry · re-momentum · lazy-leg entry · etc.

Two modes (auto-detected at startup):
  • Change Streams  – preferred; requires MongoDB replica set
  • Polling         – timestamp/signature-based fallback (standalone MongoDB)

Also maintains `state_cache` (_TradeStateCache) — a trade_id -> full
algo_trades document cache kept fresh off the SAME change events, so the
tick-driven hot path (execution_socket._load_running_trade_records) can read
"what's currently active" from memory instead of re-querying algo_trades on
every single broker tick. Read-side accelerator only: order placement still
does a fresh point-read of the one trade being acted on before committing
(same pattern live_exit_monitor.py already uses), so cache staleness can
never cause a duplicate/incorrect order — see _TradeStateCache's own
docstring. A periodic full reconciliation (STATE_RECONCILE_INTERVAL_SECONDS)
guards against any missed/mis-handled event ever silently persisting.

Change Stream reconnects resume from the last processed event via a stored
resume token (self._resume_tokens), instead of restarting from "now" — a
prior version of this file didn't do this, which meant any write that
happened during a dropped-connection window was silently never seen. Fixed
here since state_cache being briefly wrong after a reconnect is now a real
correctness concern, not just a UI-lag inconvenience.

Usage:
    from features.db_change_watcher import db_change_watcher
    db_change_watcher.start(trade_date='2026-04-22')
    ...
    db_change_watcher.stop()
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from features.mongo_data import MongoData

log = logging.getLogger(__name__)

WATCHED_COLLECTIONS = (
    'algo_trades',
    'algo_trade_positions_history',
    'algo_leg_feature_status',
)

# How often the polling fallback checks each collection (seconds)
POLL_INTERVAL_SECONDS = 1.5

# How often to refresh the trade_id → user_id cache (seconds)
CACHE_REFRESH_INTERVAL_SECONDS = 30

# How often the full trade-state cache re-syncs against Mongo regardless of
# change events received — a safety net against any missed/mis-handled event
# (same "trust but verify" pattern as the 5s TTL caches in
# live_entry_monitor.py/live_exit_monitor.py/leg_range_monitor.py).
STATE_RECONCILE_INTERVAL_SECONDS = 45

# If reconciliation hasn't succeeded within this long (watcher not running,
# stuck, or never started), callers must stop trusting the cache and fall
# back to querying Mongo directly — see _load_running_trade_records.
STATE_STALE_AFTER_SECONDS = 120

_ACTIVE_MODES = ('live', 'fast-forward', 'forward-test')


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _now_ist_date() -> str:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    total_minutes = now.hour * 60 + now.minute + 330  # UTC+5:30
    extra_days = total_minutes // 1440
    return (now.date() + timedelta(days=extra_days)).strftime('%Y-%m-%d')


# ─── Trade-user cache ─────────────────────────────────────────────────────────

class _TradeUserCache:
    """Thread-safe map: trade_id → {user_id, trade_date, activation_mode, group_id}."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, dict[str, str]] = {}
        self._last_refresh = 0.0

    # ── public API ─────────────────────────────────────────────────────────────

    def refresh(self, db: MongoData, trade_date: str) -> None:
        try:
            rows = list(db._db['algo_trades'].find(
                {'creation_ts': {'$regex': f'^{trade_date}'}},
                {'_id': 1, 'user_id': 1, 'creation_ts': 1,
                 'activation_mode': 1, 'portfolio': 1},
            ))
            new_data: dict[str, dict[str, str]] = {}
            for row in rows:
                tid = str(row.get('_id') or '').strip()
                uid = str(row.get('user_id') or '').strip()
                if not tid or not uid:
                    continue
                new_data[tid] = {
                    'user_id':         uid,
                    'trade_date':      trade_date,
                    'activation_mode': str(row.get('activation_mode') or 'live').strip(),
                    'group_id':        str(((row.get('portfolio') or {}).get('group_id')) or '').strip(),
                    'trade_id':        tid,
                }
            with self._lock:
                self._data = new_data
                self._last_refresh = time.monotonic()
            log.debug('[DB WATCHER] cache: %d trades for %s', len(new_data), trade_date)
        except Exception as exc:
            log.warning('[DB WATCHER] cache refresh error: %s', exc)

    def due_for_refresh(self) -> bool:
        return (time.monotonic() - self._last_refresh) > CACHE_REFRESH_INTERVAL_SECONDS

    def get(self, trade_id: str) -> dict[str, str] | None:
        with self._lock:
            return self._data.get(str(trade_id or '').strip())

    def active_trade_ids(self) -> list[str]:
        with self._lock:
            return list(self._data.keys())

    def lookup_or_fetch(self, db: MongoData, trade_id: str) -> dict[str, str] | None:
        """Return entry from cache; fall back to a single DB lookup if missing."""
        entry = self.get(trade_id)
        if entry:
            return entry
        try:
            row = db._db['algo_trades'].find_one(
                {'_id': trade_id},
                {'_id': 1, 'user_id': 1, 'creation_ts': 1,
                 'activation_mode': 1, 'portfolio': 1},
            )
            if not row:
                return None
            uid = str(row.get('user_id') or '').strip()
            ts  = str(row.get('creation_ts') or '')
            entry = {
                'user_id':         uid,
                'trade_date':      ts[:10] if len(ts) >= 10 else '',
                'activation_mode': str(row.get('activation_mode') or 'live').strip(),
                'group_id':        str(((row.get('portfolio') or {}).get('group_id')) or '').strip(),
                'trade_id':        trade_id,
            }
            with self._lock:
                self._data[trade_id] = entry
            return entry
        except Exception:
            return None


# ─── Trade-state cache (full documents — hot-path read accelerator) ───────────

class _TradeStateCache:
    """trade_id -> full algo_trades document (raw, as returned by Mongo /
    a Change Stream's fullDocument).

    Read-side accelerator ONLY — never the source of truth for a decision to
    place/modify an order. Callers still do a fresh point-read of the one
    trade being acted on right before committing (execution_socket already
    does this in several places, e.g. live_exit_monitor.py's "re-check fresh
    DB state after acquiring lock"), so any staleness here can at worst delay
    a trade being picked up for evaluation by up to one reconcile interval —
    it can never cause an action to be taken on wrong/stale data, since the
    actual write path re-reads before writing.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._docs: dict[str, dict[str, Any]] = {}
        self._last_reconciled = 0.0
        self._ready = False

    def is_ready(self) -> bool:
        with self._lock:
            if not self._ready:
                return False
            return (time.monotonic() - self._last_reconciled) < STATE_STALE_AFTER_SECONDS

    def due_for_reconcile(self) -> bool:
        with self._lock:
            return (time.monotonic() - self._last_reconciled) > STATE_RECONCILE_INTERVAL_SECONDS

    def put(self, trade_id: str, doc: dict[str, Any]) -> None:
        if not trade_id or not isinstance(doc, dict):
            return
        with self._lock:
            self._docs[trade_id] = doc

    def evict(self, trade_id: str) -> None:
        if not trade_id:
            return
        with self._lock:
            self._docs.pop(trade_id, None)

    def get_one(self, trade_id: str) -> dict[str, Any] | None:
        with self._lock:
            doc = self._docs.get(str(trade_id or '').strip())
            return dict(doc) if doc else None

    def get_active(self, activation_mode: str, trade_date: str = '', scope: str = '') -> list[dict[str, Any]]:
        """Active (RUNNING_STATUS, active_on_server) trades for one mode.

        trade_date, when given, matches _build_trade_query's own semantics
        exactly (creation_ts starts with trade_date) — this is required for
        parity with the direct-Mongo path this cache is standing in for;
        omitting it here while the query path filters by it would silently
        widen which trades get evaluated on a given tick (e.g. a carried-over
        trade from a prior day)."""
        from features.execution_socket import RUNNING_STATUS
        normalized_scope = str(scope or '').strip().lower()
        crypto_clause = None
        if normalized_scope in ('nse', 'crypto'):
            from features.execution_socket import is_crypto_trade_doc
            crypto_clause = is_crypto_trade_doc
        with self._lock:
            docs = list(self._docs.values())
        out: list[dict[str, Any]] = []
        for doc in docs:
            if str(doc.get('activation_mode') or '') != activation_mode:
                continue
            if not doc.get('active_on_server'):
                continue
            if str(doc.get('status') or '') != RUNNING_STATUS:
                continue
            if trade_date and not str(doc.get('creation_ts') or '').startswith(trade_date):
                continue
            if crypto_clause is not None:
                is_crypto = crypto_clause(doc)
                if normalized_scope == 'nse' and is_crypto:
                    continue
                if normalized_scope == 'crypto' and not is_crypto:
                    continue
            out.append(dict(doc))
        return out

    def refresh_one(self, db: MongoData, trade_id: str) -> None:
        """Re-fetch a single trade by _id — used when a change lands on
        algo_trade_positions_history/algo_leg_feature_status (a leg/feature
        change, not a direct algo_trades write): rather than replicate the
        merge logic for how those patch into the trade's `legs` array,
        re-reading the one owning trade document is cheap (point read by
        _id) and guarantees correctness."""
        try:
            from features.execution_socket import RUNNING_STATUS
            doc = db._db['algo_trades'].find_one({'_id': trade_id})
            if not doc:
                self.evict(trade_id)
                return
            if not doc.get('active_on_server') or str(doc.get('status') or '') != RUNNING_STATUS:
                self.evict(trade_id)
                return
            self.put(trade_id, doc)
        except Exception as exc:
            log.debug('[DB WATCHER STATE] refresh_one error trade=%s: %s', trade_id, exc)

    def reconcile(self, db: MongoData) -> None:
        try:
            from features.execution_socket import RUNNING_STATUS
            rows = list(db._db['algo_trades'].find({
                'trade_status': 1,
                'status': RUNNING_STATUS,
                'active_on_server': True,
                'activation_mode': {'$in': list(_ACTIVE_MODES)},
            }))
            new_docs = {str(row['_id']): row for row in rows if row.get('_id')}
            with self._lock:
                self._docs = new_docs
                self._last_reconciled = time.monotonic()
                self._ready = True
            log.debug('[DB WATCHER STATE] reconciled %d active trades', len(new_docs))
        except Exception as exc:
            log.warning('[DB WATCHER STATE] reconcile error: %s', exc)


# ─── Change watcher ───────────────────────────────────────────────────────────

class DbChangeWatcher:
    """
    Watches three MongoDB collections for any write event and emits
    execute_order updates to the owning user's WebSocket room.
    """

    def __init__(self) -> None:
        self._running   = False
        self._threads:  list[threading.Thread] = []
        self._cache     = _TradeUserCache()
        self.state_cache = _TradeStateCache()
        self._resume_tokens: dict[str, Any] = {}
        self._cs_ok:    bool | None = None   # None = not yet probed

    # ── Lifecycle ──────────────────────────────────────────────────────────────

    def start(self, trade_date: str = '') -> None:
        if self._running:
            return
        resolved_date = str(trade_date or '').strip() or _now_ist_date()
        self._running = True

        # Seed both caches before any worker thread starts
        db = MongoData()
        try:
            self._cache.refresh(db, resolved_date)
            self.state_cache.reconcile(db)
        finally:
            db.close()

        if self._cs_ok is None:
            self._cs_ok = self._probe_change_streams()

        if self._cs_ok:
            for coll in WATCHED_COLLECTIONS:
                t = threading.Thread(
                    target=self._cs_worker,
                    args=(coll, resolved_date),
                    daemon=True,
                    name=f'db_watcher_cs_{coll}',
                )
                t.start()
                self._threads.append(t)
            log.info('[DB WATCHER] change-stream mode, trade_date=%s', resolved_date)
        else:
            t = threading.Thread(
                target=self._poll_worker,
                args=(resolved_date,),
                daemon=True,
                name='db_watcher_poll',
            )
            t.start()
            self._threads.append(t)
            log.info('[DB WATCHER] polling mode (no replica set), trade_date=%s', resolved_date)

    def stop(self) -> None:
        self._running = False
        self._threads.clear()
        # Drop resume tokens — a token from long before the next start() could
        # be past Mongo's oplog/change-stream retention window and fail to
        # resume; the next start() reconciles from scratch anyway, so there's
        # nothing to gain by keeping a possibly-expired token around.
        self._resume_tokens.clear()
        log.info('[DB WATCHER] stopped')

    # ── Internal helpers ───────────────────────────────────────────────────────

    def _probe_change_streams(self) -> bool:
        try:
            db = MongoData()
            try:
                info = db._db.client.admin.command('replSetGetStatus')
                return isinstance(info, dict)
            except Exception:
                return False
            finally:
                db.close()
        except Exception:
            return False

    def _mark_dirty(self, db: MongoData, trade_id: str) -> None:
        from features.execution_socket import mark_execute_order_dirty
        entry = self._cache.lookup_or_fetch(db, trade_id)
        if not entry or not entry.get('user_id'):
            return
        mark_execute_order_dirty(
            user_id=entry['user_id'],
            trade_date=entry['trade_date'],
            activation_mode=entry['activation_mode'],
            group_id=entry.get('group_id', ''),
            trade_id=trade_id,
        )
        log.debug(
            '[DB WATCHER] dirty user=%s trade=%s mode=%s',
            entry['user_id'], trade_id, entry['activation_mode'],
        )

    # ── Change Stream worker (one thread per collection) ───────────────────────

    def _cs_worker(self, coll_name: str, trade_date: str) -> None:
        pipeline = [{'$match': {
            'operationType': {'$in': ['insert', 'update', 'replace', 'delete']},
        }}]
        # Only one of the three collection threads drives the periodic
        # full-state reconcile — all three would otherwise fire it near-
        # simultaneously (harmless, just redundant Mongo round-trips).
        drive_reconcile = coll_name == 'algo_trades'
        while self._running:
            db = MongoData()
            try:
                col = db._db[coll_name]
                resume_token = self._resume_tokens.get(coll_name)
                watch_kwargs: dict[str, Any] = {'full_document': 'updateLookup', 'max_await_time_ms': 2000}
                if resume_token:
                    watch_kwargs['resume_after'] = resume_token
                with col.watch(pipeline, **watch_kwargs) as stream:
                    while self._running:
                        if self._cache.due_for_refresh():
                            self._cache.refresh(db, trade_date)
                        if drive_reconcile and self.state_cache.due_for_reconcile():
                            self.state_cache.reconcile(db)

                        change = stream.try_next()
                        if change is None:
                            time.sleep(0.05)
                            continue

                        self._resume_tokens[coll_name] = change.get('_id')
                        self._apply_state_change(db, coll_name, change)
                        trade_id = self._trade_id_from_change(coll_name, change)
                        if trade_id:
                            self._mark_dirty(db, trade_id)
            except Exception as exc:
                if self._running:
                    # A resume token past Mongo's oplog/change-stream retention
                    # window fails to resume — drop it and fall back to
                    # watching from "now" rather than looping on the same
                    # error forever; the periodic reconcile() call above
                    # covers whatever gap this causes.
                    if resume_token is not None and self._resume_tokens.get(coll_name) == resume_token:
                        self._resume_tokens.pop(coll_name, None)
                    log.warning(
                        '[DB WATCHER CS] coll=%s error: %s — retry in 3s',
                        coll_name, exc,
                    )
                    time.sleep(3)
            finally:
                db.close()

    def _apply_state_change(self, db: MongoData, coll_name: str, change: dict[str, Any]) -> None:
        """Keep state_cache in sync with this change event — the piece that
        lets execution_socket._load_running_trade_records read from memory
        instead of querying algo_trades on every tick."""
        op = str(change.get('operationType') or '')
        try:
            if coll_name == 'algo_trades':
                if op == 'delete':
                    doc_key = change.get('documentKey') or {}
                    trade_id = str(doc_key.get('_id') or '').strip()
                    if trade_id:
                        self.state_cache.evict(trade_id)
                    return
                full_doc: dict = change.get('fullDocument') or {}
                trade_id = str(full_doc.get('_id') or '').strip()
                if not trade_id:
                    return
                from features.execution_socket import RUNNING_STATUS
                if full_doc.get('active_on_server') and str(full_doc.get('status') or '') == RUNNING_STATUS:
                    self.state_cache.put(trade_id, full_doc)
                else:
                    self.state_cache.evict(trade_id)
                return

            # algo_trade_positions_history / algo_leg_feature_status: a leg or
            # feature-status change, not a direct algo_trades write — re-read
            # the one owning trade rather than reconstructing the merge here.
            if op == 'delete':
                return  # documentKey has no trade_id for these two collections
            full_doc = change.get('fullDocument') or {}
            trade_id = str(full_doc.get('trade_id') or '').strip()
            if trade_id:
                self.state_cache.refresh_one(db, trade_id)
        except Exception as exc:
            log.debug('[DB WATCHER STATE] apply_state_change error coll=%s: %s', coll_name, exc)

    @staticmethod
    def _trade_id_from_change(coll_name: str, change: dict[str, Any]) -> str:
        op = str(change.get('operationType') or '')
        if op == 'delete':
            if coll_name == 'algo_trades':
                doc_key = change.get('documentKey') or {}
                return str(doc_key.get('_id') or '').strip()
            # For history/feature deletes we don't easily get trade_id; skip
            return ''
        full_doc: dict = change.get('fullDocument') or {}
        if coll_name == 'algo_trades':
            return str(full_doc.get('_id') or '').strip()
        # algo_trade_positions_history and algo_leg_feature_status both have trade_id
        return str(full_doc.get('trade_id') or '').strip()

    # ── Polling worker (fallback for standalone MongoDB) ──────────────────────

    def _poll_worker(self, trade_date: str) -> None:
        """
        Poll all three collections every POLL_INTERVAL_SECONDS.
        Detects changes by comparing a lightweight signature of key fields.
        Emits dirty marks only for rows whose signature changed since last poll.
        """
        # sig_key → last known signature string
        prev_sigs: dict[str, str] = {}

        while self._running:
            db = MongoData()
            try:
                if self._cache.due_for_refresh():
                    self._cache.refresh(db, trade_date)
                # No Change Stream in this fallback mode — state_cache can't
                # be kept fresh off events, so it leans entirely on this
                # periodic reconcile instead. Bounded staleness (up to
                # STATE_RECONCILE_INTERVAL_SECONDS) instead of real-time, but
                # still far cheaper than a full query on every broker tick.
                if self.state_cache.due_for_reconcile():
                    self.state_cache.reconcile(db)

                active_ids = self._cache.active_trade_ids()
                if not active_ids:
                    db.close()
                    time.sleep(POLL_INTERVAL_SECONDS)
                    continue

                dirty: set[str] = set()

                # ── algo_trades ──────────────────────────────────────────────
                for row in db._db['algo_trades'].find(
                    {'_id': {'$in': active_ids}},
                    {'_id': 1, 'updated_at': 1, 'trade_status': 1,
                     'status': 1, 'legs': 1},
                ):
                    tid = str(row.get('_id') or '').strip()
                    if not tid:
                        continue
                    legs = row.get('legs') or []
                    sig = (
                        str(row.get('updated_at') or '')
                        + str(row.get('trade_status') or '')
                        + str(row.get('status') or '')
                        + str(len(legs))
                        # include per-leg SL so trail-SL moves are caught
                        + '|'.join(
                            str(lg.get('current_sl_price') or '') + str(lg.get('display_sl_value') or '')
                            for lg in legs if isinstance(lg, dict)
                        )
                    )
                    key = f'at:{tid}'
                    if key in prev_sigs and prev_sigs[key] != sig:
                        dirty.add(tid)
                    prev_sigs[key] = sig

                # ── algo_trade_positions_history ─────────────────────────────
                for row in db._db['algo_trade_positions_history'].find(
                    {'trade_id': {'$in': active_ids}},
                    {'_id': 1, 'trade_id': 1, 'status': 1, 'updated_at': 1,
                     'exit_price': 1, 'current_sl_price': 1, 'exit_trade': 1},
                ):
                    tid = str(row.get('trade_id') or '').strip()
                    rid = str(row.get('_id') or '').strip()
                    if not tid or not rid:
                        continue
                    sig = (
                        str(row.get('updated_at') or '')
                        + str(row.get('status') or '')
                        + str(row.get('exit_price') or '')
                        + str(row.get('current_sl_price') or '')
                        + str(row.get('exit_trade') or '')
                    )
                    key = f'ph:{rid}'
                    if key in prev_sigs and prev_sigs[key] != sig:
                        dirty.add(tid)
                    prev_sigs[key] = sig

                # ── algo_leg_feature_status ──────────────────────────────────
                for row in db._db['algo_leg_feature_status'].find(
                    {'trade_id': {'$in': active_ids}},
                    {'_id': 1, 'trade_id': 1, 'updated_at': 1,
                     'base_trigger_value': 1, 'next_trigger_value': 1, 'enabled': 1},
                ):
                    tid = str(row.get('trade_id') or '').strip()
                    rid = str(row.get('_id') or '').strip()
                    if not tid or not rid:
                        continue
                    sig = (
                        str(row.get('updated_at') or '')
                        + str(row.get('base_trigger_value') or '')
                        + str(row.get('next_trigger_value') or '')
                        + str(row.get('enabled') or '')
                    )
                    key = f'fs:{rid}'
                    if key in prev_sigs and prev_sigs[key] != sig:
                        dirty.add(tid)
                    prev_sigs[key] = sig

                for tid in dirty:
                    self._mark_dirty(db, tid)

            except Exception as exc:
                log.warning('[DB WATCHER POLL] error: %s', exc)
            finally:
                db.close()

            time.sleep(POLL_INTERVAL_SECONDS)


# ── Module-level singleton ────────────────────────────────────────────────────

db_change_watcher = DbChangeWatcher()
