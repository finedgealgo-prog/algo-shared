"""
mtm_window_config.py
-----------------------
DB-backed start/end time-of-day config for the MTM historical graph's
default request window (algo-admin's FastForward.tsx, handleGroupMtmGraph)
— separate NSE and crypto windows, since NSE has a fixed 09:16-15:40
trading session while crypto (BTC/ETH, 24/7) has no such concept and
instead uses a fixed daily rollover boundary.

Read once per process and cached in-process (module-level global) — these
values change rarely (an NSE session-time tweak, a different crypto
rollover hour), so there's no reason to hit Mongo on every single MTM
graph open. Whoever needs to change it edits the Mongo doc directly; the
*next* algo.trade restart picks it up — no code deploy needed for a pure
time-window change, which is the whole point of keeping this in DB instead
of hardcoded in FastForward.tsx (where a literal "T09:15" string used to
live, wrong for crypto and requiring a frontend rebuild+deploy to change
even for NSE).

Collection: mtm_window_config (single doc, no query key needed — only one
document ever exists here). Seeded with sensible defaults on first read if
missing, so this works out of the box without a manual DB insert.
"""

from __future__ import annotations

import logging

log = logging.getLogger(__name__)

COLLECTION = "mtm_window_config"

_DEFAULT_CONFIG = {
    # True UTC, per mtm_historical_data.py's _normalize_range_ts contract
    # (03:45 UTC = 09:15 IST market open, 10:00 UTC = 15:30 IST close) — these
    # HH:MM values go straight into start_dt/end_dt on /mtm/historical-data,
    # which reads them as literal UTC, not IST. 03:46/10:10 = 09:16/15:40 IST
    # (the +1min/+10min open/close buffer this file has always used).
    "nse": {"start_hhmm": "03:46", "end_hhmm": "10:10"},
    # start_day_offset=-1/end_day_offset=0: previous calendar day at
    # start_hhmm through today at end_hhmm — a ~24h rolling window anchored
    # to a fixed daily boundary rather than midnight, since crypto trades
    # 24/7 and has no natural "session start" the way NSE's 09:16 open does.
    "crypto": {"start_hhmm": "17:31", "start_day_offset": -1, "end_hhmm": "17:29", "end_day_offset": 0},
}

_cache: dict | None = None


def get_mtm_window_config(db) -> dict:
    """Returns the cached config, reading (and seeding, if empty) Mongo
    exactly once per process. `db` is a MongoData-style wrapper (._db)."""
    global _cache
    if _cache is not None:
        return _cache

    col = db._db[COLLECTION]
    doc = col.find_one({}, {"_id": 0})
    if not doc:
        col.insert_one(dict(_DEFAULT_CONFIG))
        doc = dict(_DEFAULT_CONFIG)
        log.info("[mtm_window_config] seeded default config into Mongo: %s", doc)

    _cache = doc
    return _cache
