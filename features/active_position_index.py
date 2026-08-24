"""
active_position_index.py
──────────────────────────
Token-indexed in-memory reverse index for OPEN positions — the fix for
kite_event.broker_live_tick() / trading_core.process_broker_tick()'s
full-scan-of-all-running-trades-on-every-tick problem.

The problem (verified by reading the actual code, not guessed):
  kite_event.py:120-126 — broker_live_tick() loads ALL running trades for
    an activation_mode via db._db['algo_trades'].find(_trade_query) on
    EVERY broker tick.
  trading_core.py:3947 — process_broker_tick() then iterates ALL of them,
    doing 2 Mongo round-trips PER TRADE (_populate_legs_from_history,
    algo_trade_positions_history.find), BEFORE ever checking whether that
    trade's legs match the tick's tokens.
At crore-scale, with ticks arriving continuously all day (not a one-time
burst like entry), this is the dominant cost — worse than the entry burst
problem because it never stops.

The fix: keep dict[token] -> set[trade_id] for trades with at least one
OPEN leg subscribed to that token. A tick's broker_ltp_map keys are looked
up here FIRST — only matching trade_ids are fetched from Mongo (a small
$in query), instead of every running trade for the whole mode.

Freshness model — reconciliation, NOT write-site hooks:
  Rebuilt on a periodic background timer (default 5s) by re-querying
  algo_trade_positions_history for open legs (exit_trade is None) of
  today's running trades. Deliberately NOT wired into every entry/exit
  write site across execution_socket.py (~15,000 lines, many exit_trade
  write locations) — hooking all of those correctly would be its own large,
  risky change touching real money exit logic. Periodic reconciliation is a
  pure READ-SIDE optimization: it never writes anything, never changes
  entry/exit behavior, and self-heals from any timing gap within one
  reconciliation interval.

Fail-safe contract: get_running_trades_for_tick() returns None whenever the
index isn't ready (process just started, or this activation_mode/trade_date
hasn't been indexed yet) — the caller (kite_event.broker_live_tick) MUST
fall back to its existing full-scan query on None, never to "no trades
checked". A stale/empty index degrades to today's known-correct (if slower)
behavior, never to a silently-unmonitored position. See the one-line
integration in kite_event.py.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import defaultdict
from typing import Iterable

log = logging.getLogger(__name__)

RECONCILE_INTERVAL_SECONDS = 5.0
_STALE_AFTER_SECONDS = RECONCILE_INTERVAL_SECONDS * 4   # miss a few cycles before distrusting the index

ACTIVATION_MODES = ("live", "fast-forward", "forward-test")


class ActivePositionIndex:
    def __init__(self) -> None:
        self._token_to_trade_ids: dict[str, set[str]] = defaultdict(set)
        self._indexed_at: dict[str, float] = {}   # "mode:date" -> last successful rebuild ts
        self._lock = threading.Lock()

    def is_ready(self, activation_mode: str, trade_date: str) -> bool:
        with self._lock:
            ts = self._indexed_at.get(f"{activation_mode}:{trade_date}", 0.0)
        return ts > 0 and (time.time() - ts) < _STALE_AFTER_SECONDS

    def trade_ids_for_tokens(self, tokens: Iterable[str]) -> set[str]:
        with self._lock:
            out: set[str] = set()
            for tok in tokens:
                matches = self._token_to_trade_ids.get(str(tok))
                if matches:
                    out |= matches
            return out

    def rebuild(self, db, activation_mode: str, trade_date: str) -> int:
        """
        Reconcile this (activation_mode, trade_date) partition from
        algo_trade_positions_history. Cheap, indexed query — call on a
        background timer only, NEVER from the tick hot path. Returns the
        number of open legs indexed, or -1 on error (index for this
        partition is left at its previous state, not cleared, on error —
        stale-but-present beats empty-and-wrong).
        """
        from features.execution_socket import _build_trade_query

        try:
            trade_query = _build_trade_query(
                trade_date, activation_mode=activation_mode,
                statuses=["StrategyStatus.Live_Running"],
            )
            trade_ids = [str(d["_id"]) for d in db._db["algo_trades"].find(trade_query, {"_id": 1})]

            new_map: dict[str, set[str]] = defaultdict(set)
            count = 0
            if trade_ids:
                open_docs = db._db["algo_trade_positions_history"].find(
                    {"trade_id": {"$in": trade_ids}, "exit_trade": None},
                    {"trade_id": 1, "token": 1, "instrument_token": 1,
                     "entry_trade.token": 1, "entry_trade.instrument_token": 1},
                )
                for doc in open_docs:
                    trade_id = str(doc.get("trade_id") or "")
                    entry_trade = doc.get("entry_trade") if isinstance(doc.get("entry_trade"), dict) else {}
                    tok = str(
                        doc.get("token") or doc.get("instrument_token")
                        or entry_trade.get("token") or entry_trade.get("instrument_token") or ""
                    ).strip()
                    if trade_id and tok:
                        new_map[tok].add(trade_id)
                        count += 1

            with self._lock:
                # Replace only what THIS partition's trades contributed —
                # tokens belonging to trade_ids outside this query (other
                # modes/dates already indexed) are left untouched.
                queried_ids = set(trade_ids)
                for tok, ids in list(self._token_to_trade_ids.items()):
                    remaining = ids - queried_ids
                    if remaining:
                        self._token_to_trade_ids[tok] = remaining
                    elif tok in self._token_to_trade_ids:
                        del self._token_to_trade_ids[tok]
                for tok, ids in new_map.items():
                    self._token_to_trade_ids[tok] |= ids
                self._indexed_at[f"{activation_mode}:{trade_date}"] = time.time()

            return count
        except Exception as exc:
            log.error("[active_position_index] rebuild error mode=%s date=%s: %s", activation_mode, trade_date, exc)
            return -1


# ─── Module-level singleton + background reconciler ────────────────────────

_default_index = ActivePositionIndex()
_reconciler_thread: threading.Thread | None = None
_reconciler_lock = threading.Lock()


def get_default_index() -> ActivePositionIndex:
    return _default_index


def ensure_reconciler_started() -> None:
    global _reconciler_thread
    if _reconciler_thread is not None:
        return
    with _reconciler_lock:
        if _reconciler_thread is not None:
            return
        _reconciler_thread = threading.Thread(
            target=_reconcile_loop, daemon=True, name="active_position_index_reconciler",
        )
        _reconciler_thread.start()
        log.info("[active_position_index] reconciler started interval=%ss", RECONCILE_INTERVAL_SECONDS)


def _reconcile_loop() -> None:
    from datetime import datetime, timedelta, timezone
    from features.mongo_data import MongoData

    db = MongoData()
    while True:
        try:
            trade_date = (
                datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=5, minutes=30)
            ).strftime("%Y-%m-%d")
            for mode in ACTIVATION_MODES:
                _default_index.rebuild(db, mode, trade_date)
        except Exception as exc:
            log.error("[active_position_index] reconcile loop error: %s", exc)
        time.sleep(RECONCILE_INTERVAL_SECONDS)


# ─── Integration point for kite_event.broker_live_tick ─────────────────────

def get_running_trades_for_tick(
    db, activation_mode: str, trade_date: str, broker_ltp_map: dict,
) -> "list[dict] | None":
    """
    Returns only the trade docs relevant to this tick's tokens, via the
    index — or None if the index isn't ready (caller MUST fall back to its
    existing full-scan query, never treat None as "zero trades").
    """
    ensure_reconciler_started()
    if not _default_index.is_ready(activation_mode, trade_date):
        return None

    trade_ids = _default_index.trade_ids_for_tokens(broker_ltp_map.keys())
    if not trade_ids:
        return []

    from bson import ObjectId
    try:
        query = {"_id": {"$in": [ObjectId(tid) for tid in trade_ids]}}
    except Exception:
        query = {"_id": {"$in": list(trade_ids)}}
    return list(db._db["algo_trades"].find(query))
