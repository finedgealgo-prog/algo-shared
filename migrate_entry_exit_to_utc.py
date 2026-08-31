"""
One-time migration: convert entry_time/exit_time/check_after_ts on existing
algo_trades documents from the legacy IST wall-clock convention
("YYYY-MM-DD HH:MM:SS", meaning NSE market-hour clock time) to true UTC ISO
("YYYY-MM-DDTHH:MM:SS.000Z").

Why this is needed: the frontend (PortfolioActivation.tsx) and the live/
fast-forward gating code (live_entry_monitor.py, live_exit_monitor.py,
execution_socket.py's _live_minute_tick, algo.trade/api.py's live branch)
now build and compare these fields as true UTC. Any trade activated BEFORE
this migration still has the old IST-labeled strings in the DB — without
converting them, their entry/exit gate would be compared against the new
UTC "now" and misfire by ~5:30 hours (or never fire).

Idempotent: skips any value that already carries a UTC marker ('Z' or an
explicit '+00:00' offset), so re-running this script is safe.

Usage (run from the shared/ directory, same convention as add_admin_user.py):
    python3 migrate_entry_exit_to_utc.py            # dry run, prints planned changes
    python3 migrate_entry_exit_to_utc.py --apply     # actually writes the updates

Connects via features.mongo_data.MongoData — respects whatever
MONGO_LIVE_DB_CONNECT is currently set to in that file, so point it at the
right environment (local/live) before running with --apply.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone

from features.mongo_data import MongoData

FIELDS = ('entry_time', 'exit_time', 'check_after_ts')
IST_OFFSET = timedelta(hours=5, minutes=30)


def is_explicit_utc(value: str) -> bool:
    text = value.strip()
    return text.endswith('Z') or text.endswith('+00:00') or text.endswith('+0000')


def ist_wall_clock_to_utc_iso(value: str) -> str | None:
    """
    Parse a legacy 'YYYY-MM-DD HH:MM:SS(.ffffff)?' (or with 'T' separator)
    IST wall-clock string and return the true-UTC ISO equivalent. Returns
    None if the value doesn't match the expected legacy shape (left alone).
    """
    text = value.strip().replace('T', ' ')
    for fmt in ('%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %H:%M:%S'):
        try:
            naive_ist = datetime.strptime(text, fmt)
            break
        except ValueError:
            continue
    else:
        return None
    utc_dt = (naive_ist - IST_OFFSET).replace(tzinfo=timezone.utc)
    return utc_dt.strftime('%Y-%m-%dT%H:%M:%S.') + f'{utc_dt.microsecond // 1000:03d}Z'


def main() -> None:
    apply = '--apply' in sys.argv
    db = MongoData()
    col = db._db['algo_trades']

    planned = 0
    updated = 0
    skipped_already_utc = 0
    skipped_unparseable = 0

    for doc in col.find({}, {field: 1 for field in FIELDS} | {'_id': 1}):
        updates = {}
        for field in FIELDS:
            raw = doc.get(field)
            if not isinstance(raw, str) or not raw.strip():
                continue
            if is_explicit_utc(raw):
                skipped_already_utc += 1
                continue
            converted = ist_wall_clock_to_utc_iso(raw)
            if converted is None:
                skipped_unparseable += 1
                print(f'[SKIP unparseable] _id={doc["_id"]} {field}={raw!r}')
                continue
            updates[field] = converted

        if not updates:
            continue

        planned += 1
        print(f'_id={doc["_id"]}  ' + '  '.join(f'{k}: {doc.get(k)!r} -> {v!r}' for k, v in updates.items()))

        if apply:
            col.update_one({'_id': doc['_id']}, {'$set': updates})
            updated += 1

    print()
    print(f'Documents needing conversion: {planned}')
    print(f'Already-UTC field values skipped: {skipped_already_utc}')
    print(f'Unparseable field values skipped (left untouched): {skipped_unparseable}')
    if apply:
        print(f'Documents updated: {updated}')
    else:
        print('Dry run only — re-run with --apply to write these changes.')


if __name__ == '__main__':
    main()
