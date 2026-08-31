"""
One-time migration: convert every remaining naive/IST-labeled timestamp
field across the platform's MongoDB collections to true UTC ISO
("YYYY-MM-DDTHH:MM:SS.000Z"). Generalizes migrate_entry_exit_to_utc.py
(which already handled algo_trades.entry_time/exit_time/check_after_ts)
to the rest of the collections found during the platform-wide
UTC-standardization pass — see project memory / plan
"platform-wide-utc-timestamp-standardization".

Why this is needed: every writer for these fields has now been fixed to
store explicit UTC going forward, but documents written before that fix
deployed still have the old naive-local-clock strings — some of them IST
(e.g. algo.terminal's datetime.now(IST)-based fields, option_chain_
historical_data's AlgoTest-echoed IST candle), some of them already-UTC-
valued-but-unmarked (any naked datetime.now() call, since production's
system clock is UTC — see project memory "utc-standardization"). Both
cases are handled by the same conversion: parse as a naive IST wall clock
and subtract the IST offset, EXCEPT for the collections flagged
already_utc_valued=True below, where the naive value is already a true UTC
instant and only needs the 'Z' marker added, not a numeric shift.

Idempotent: skips any value that already carries a UTC marker ('Z' or an
explicit '+00:00'/'+0000' offset), so re-running this script is safe.
Supports dotted paths for nested fields (e.g. 'entry_trade.trigger_timestamp').

Usage (run from the shared/ directory, same convention as
migrate_entry_exit_to_utc.py / add_admin_user.py):
    python3 migrate_all_timestamps_to_utc.py                     # dry run, all collections
    python3 migrate_all_timestamps_to_utc.py --apply              # write, all collections
    python3 migrate_all_timestamps_to_utc.py --only algo_trades   # single collection, dry run
    python3 migrate_all_timestamps_to_utc.py --only algo_trades --apply

Connects via features.mongo_data.MongoData — respects whatever
MONGO_LIVE_DB_CONNECT is currently set to in that file, so point it at the
right environment (local/live) before running with --apply.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone

from features.mongo_data import MongoData

IST_OFFSET = timedelta(hours=5, minutes=30)

# (collection, [field paths], already_utc_valued)
#
# already_utc_valued=False (default): the naive string is IST wall-clock
# (e.g. algo.terminal's old datetime.now(IST) writes, AlgoTest's echoed
# IST 'candle') — subtract IST_OFFSET to get the true UTC instant.
#
# already_utc_valued=True: the naive string was already a true UTC instant
# (produced by a naked datetime.now() on this platform's UTC-clock
# production boxes — see project memory "utc-standardization") — just
# attach the 'Z' marker, no numeric shift. Getting this flag wrong for a
# given collection silently shifts every timestamp by 5:30h in the wrong
# direction, so each entry below is annotated with which case it is and
# why — verify against a fresh sample document if extending this list.
MIGRATIONS: list[tuple[str, list[str], bool]] = [
    # algo_trades: entry_time/exit_time/check_after_ts already migrated by
    # migrate_entry_exit_to_utc.py — creation_ts/last_activation_ts were
    # missed. Written via to_utc_iso(datetime.utcnow()-derived now_ts) —
    # already UTC-valued.
    ("algo_trades", ["creation_ts", "last_activation_ts"], True),

    # algo_trade_positions_history: written by execution_socket.py /
    # async_entry_engine.py / live_monitor_service.py, all naked
    # datetime.now() on production's UTC-clock boxes — already UTC-valued.
    # (live_monitor_service.py's _now_iso() was the one exception — it
    # shifted +5:30 while still claiming 'Z'; already fixed at the source,
    # existing bad rows from that bug are unfortunately indistinguishable
    # from correct ones here and are not specially handled.)
    ("algo_trade_positions_history", [
        "entry_trade.trigger_timestamp", "entry_trade.traded_timestamp", "entry_trade.exchange_timestamp",
        "exit_trade.trigger_timestamp", "exit_trade.traded_timestamp", "exit_trade.exchange_timestamp",
        "entry_timestamp", "exit_timestamp", "momentum_reference_set_at", "momentum_triggered_at", "creation_ts",
    ], True),

    # active_option_tokens: created_at/updated_at, naked datetime.now() — UTC-valued.
    ("active_option_tokens", ["created_at", "updated_at"], True),

    # kite_market_config: login_time/expiry_time, naked datetime.now() — UTC-valued.
    ("kite_market_config", ["login_time", "expiry_time"], True),

    # algo_leg_feature_status: created_at/updated_at/disabled_at — UTC-valued.
    ("algo_leg_feature_status", ["created_at", "updated_at", "disabled_at"], True),

    # crypto_simulator_triggers: created_at/updated_at — UTC-valued.
    ("crypto_simulator_triggers", ["created_at", "updated_at"], True),

    # option_chain_index_spot: timestamp — mixed source (Kite path already
    # UTC-valued; Dhan path was IST-valued before dhan_ticker.py's
    # _handle_binary fix). Treated as UTC-valued here since Kite is the
    # dominant writer and the Dhan-sourced fraction of pre-fix rows is a
    # comparatively small, already-stale slice — flagged for manual spot
    # review if this proves wrong on your data.
    ("option_chain_index_spot", ["timestamp"], True),

    ("simulator_triggers", ["created_at", "updated_at"], True),
    ("simulator_new_positions", ["created_at", "triggered_at"], True),

    # terminal_orders/terminal_positions/terminal_balances: algo.terminal's
    # OLD writer used datetime.now(IST) explicitly — these are genuinely
    # IST wall-clock, need the numeric shift.
    ("terminal_orders", ["placed_at"], False),
    ("terminal_positions", ["created_at", "updated_at"], False),
    ("terminal_balances", ["created_at", "updated_at"], False),

    ("mtm_leg_intraday_cache", ["timestamp"], True),

    # stock_data.option_chain: the live 1-min-snapshot collection (NSE +
    # crypto collectors) — short-retention, daily-exported-then-cleared, so
    # pre-fix rows roll off on their own; included for completeness in case
    # the export/clear cycle has fallen behind. Naked datetime.now() on
    # production — UTC-valued.
    ("option_chain", ["timestamp"], True),

    # option_chain_historical_data: AlgoTest-backfill rows echo AlgoTest's
    # own 'candle' param, which is IST (see algotest_option_chain_sync.py's
    # _parse_response fix) — genuinely IST, needs the shift. The live-
    # snapshot writer (service.py's sync_live_option_chain_snapshot) was
    # already UTC (via _IST-then-shift bug — see its fix) OR now genuinely
    # UTC post-fix; both existing-data cases are IST-shaped strings today,
    # so this collection as a whole is treated as needing the shift. Large
    # collection — run last, spot-check the dry-run output carefully before
    # --apply.
    ("option_chain_historical_data", ["timestamp"], False),

    # algo_trade_notification: timestamp, written via notification_manager.py's
    # _now_iso() — already true UTC.
    ("algo_trade_notification", ["timestamp"], True),

    # algo_borker_stoploss_settings: creation_ts/updated_ts via to_utc_iso(),
    # lock_activated_at via ctx.now_ts (threaded from the same fixed tick
    # pipeline) — all UTC-valued.
    ("algo_borker_stoploss_settings", ["creation_ts", "updated_ts", "lock_activated_at"], True),
]


def is_explicit_utc(value: str) -> bool:
    text = value.strip()
    return text.endswith('Z') or text.endswith('+00:00') or text.endswith('+0000')


def _parse_naive(value: str) -> datetime | None:
    text = value.strip().replace('T', ' ')
    for fmt in ('%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M'):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def convert_value(value: str, already_utc_valued: bool) -> str | None:
    """Returns the true-UTC ISO equivalent, or None if unparseable (left alone)."""
    naive = _parse_naive(value)
    if naive is None:
        return None
    utc_dt = naive if already_utc_valued else naive - IST_OFFSET
    utc_dt = utc_dt.replace(tzinfo=timezone.utc)
    return utc_dt.strftime('%Y-%m-%dT%H:%M:%S.') + f'{utc_dt.microsecond // 1000:03d}Z'


def _get_nested(doc: dict, dotted_path: str):
    node = doc
    for part in dotted_path.split('.'):
        if not isinstance(node, dict):
            return None
        node = node.get(part)
    return node


def migrate_collection(db, collection: str, fields: list[str], already_utc_valued: bool, apply: bool) -> dict:
    col = db._db[collection]
    projection = {f.split('.')[0]: 1 for f in fields} | {'_id': 1}

    planned = 0
    updated = 0
    skipped_already_utc = 0
    skipped_unparseable = 0

    for doc in col.find({}, projection):
        updates = {}
        for field in fields:
            raw = _get_nested(doc, field)
            if not isinstance(raw, str) or not raw.strip():
                continue
            if is_explicit_utc(raw):
                skipped_already_utc += 1
                continue
            converted = convert_value(raw, already_utc_valued)
            if converted is None:
                skipped_unparseable += 1
                print(f'[SKIP unparseable] {collection} _id={doc["_id"]} {field}={raw!r}')
                continue
            updates[field] = converted

        if not updates:
            continue

        planned += 1
        print(f'{collection} _id={doc["_id"]}  ' + '  '.join(f'{k}: {_get_nested(doc, k)!r} -> {v!r}' for k, v in updates.items()))

        if apply:
            col.update_one({'_id': doc['_id']}, {'$set': updates})
            updated += 1

    return {
        'planned': planned, 'updated': updated,
        'skipped_already_utc': skipped_already_utc, 'skipped_unparseable': skipped_unparseable,
    }


def main() -> None:
    apply = '--apply' in sys.argv
    only: str | None = None
    if '--only' in sys.argv:
        only = sys.argv[sys.argv.index('--only') + 1]

    db = MongoData()

    targets = [m for m in MIGRATIONS if only is None or m[0] == only]
    if not targets:
        print(f'No migration entry matches --only {only!r}.')
        return

    grand_total_planned = 0
    grand_total_updated = 0

    for collection, fields, already_utc_valued in targets:
        print(f'\n=== {collection} ({"UTC-valued, marker only" if already_utc_valued else "IST wall-clock, shifting -5:30"}) ===')
        result = migrate_collection(db, collection, fields, already_utc_valued, apply)
        grand_total_planned += result['planned']
        grand_total_updated += result['updated']
        print(
            f'  documents needing conversion: {result["planned"]}  |  '
            f'already-UTC skipped: {result["skipped_already_utc"]}  |  '
            f'unparseable skipped: {result["skipped_unparseable"]}'
            + (f'  |  updated: {result["updated"]}' if apply else '')
        )

    print(f'\nTotal documents needing conversion across {len(targets)} collection(s): {grand_total_planned}')
    if apply:
        print(f'Total documents updated: {grand_total_updated}')
    else:
        print('Dry run only — re-run with --apply to write these changes.')


if __name__ == '__main__':
    main()
