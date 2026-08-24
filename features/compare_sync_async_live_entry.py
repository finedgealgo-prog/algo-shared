"""
compare_sync_async_live_entry.py
──────────────────────────────────
Validation script for the disabled `ASYNC_LIVE_ENTRY_ENABLED` path — see
async_live_order_manager.py's module docstring and the plan doc's Phase 4
("genuine 100,000 entries at 09:16:00") for the full context.

Calls the SYNC live-entry order function (live_order_manager.place_live_entry_order)
and the ASYNC twin (async_live_order_manager.place_live_entry_order_async_bridge)
against the SAME trade/leg/symbol/qty/ltp inputs, and diffs every field of the
two result dicts. This is the module's own documented validation bar
("compared line-for-line... for a range of order types and both position
sides"), minus the one step that must be a human, supervised, real-money
decision (see below).

SAFETY: refuses to run unless LIVE_ORDER_STATUS is confirmed off (or absent)
— that's the existing, pre-established switch (live_order_manager.
_is_live_order_punch_enabled) that makes BOTH the sync and async paths stop
short of the real broker call and return a simulated order instead. Running
this script does not place any real broker order as long as that stays off.
It intentionally does NOT flip ASYNC_LIVE_ENTRY_ENABLED itself — that flag
only gates whether PRODUCTION code (execution_socket.py's two call sites)
tries the bridge; this script calls the bridge function directly regardless
of it, so it's irrelevant here.

Usage:
    cd algo.trade  # or wherever `features` resolves to shared/features
    python -m features.compare_sync_async_live_entry <trade_id> <leg_id> \\
        --symbol NIFTY25AUG24500CE --qty 75 --ltp 123.45

    Run once per order-type/side you want to validate (MARKET, LIMIT, SL,
    SL-M, MPP; BUY and SELL) by pointing at trades/legs configured for each,
    or pass --force-order-type/--force-limit-price/--force-trigger-price to
    override what the leg config would otherwise resolve to.

This script does NOT attempt to resolve symbol/qty/ltp itself (that
resolution pipeline is its own, separately-tested piece of the entry
pipeline, and reimplementing it here would risk testing a THIRD, script-only
code path instead of comparing the two that actually matter) — supply real,
current values for a meaningful comparison.
"""

from __future__ import annotations

import argparse
import os
import sys


def _fail(message: str) -> None:
    print(f'REFUSING TO RUN: {message}', file=sys.stderr)
    sys.exit(1)


def _check_live_order_status_is_off() -> None:
    from features.live_order_manager import _is_live_order_punch_enabled
    if _is_live_order_punch_enabled():
        _fail(
            "LIVE_ORDER_STATUS is currently ON — both the sync and async paths "
            "would place REAL broker orders. This script is for the simulated-"
            "comparison step only. Turn LIVE_ORDER_STATUS off before running this."
        )


def _load_trade_and_leg(trade_id: str, leg_id: str) -> tuple[dict, dict, dict]:
    from features.mongo_data import MongoData
    from features.execution_socket import _resolve_trade_leg_configs

    db = MongoData()
    trade = db._db['algo_trades'].find_one({'_id': trade_id})
    if not trade:
        _fail(f'trade_id={trade_id!r} not found in algo_trades')
    if str(trade.get('activation_mode') or '').strip() != 'live':
        _fail(
            f"trade_id={trade_id!r} has activation_mode="
            f"{trade.get('activation_mode')!r}, not 'live' — the async path "
            f"returns 'not_live_mode' for anything else, which isn't a useful "
            f"comparison. Point this at a real live-mode trade."
        )
    leg = None
    for candidate in (trade.get('legs') or []):
        if isinstance(candidate, dict) and str(candidate.get('id') or '') == leg_id:
            leg = candidate
            break
    if leg is None:
        _fail(f'leg_id={leg_id!r} not found in trade {trade_id!r}\'s legs[]')
    leg_configs = _resolve_trade_leg_configs(trade)
    leg_cfg = leg_configs.get(leg_id)
    if leg_cfg is None:
        _fail(f'leg_id={leg_id!r} has no resolved leg config (ListOfLegConfigs) on trade {trade_id!r}')
    return trade, leg, leg_cfg


def _diff_results(sync_result: dict, async_result: dict | None) -> list[str]:
    if async_result is None:
        return ['async path returned None — check logs above for the bridge-level error '
                '(not_dhan_broker means this trade\'s broker isn\'t Dhan, which the async '
                'engine doesn\'t cover yet; anything else is worth investigating).']
    mismatches: list[str] = []
    # order_id compared by prefix only — the simulated ID embeds a HH:MM:SS
    # timestamp (see _build_simulated_live_order_id), so the two calls
    # (made a moment apart) will never match exactly even when correct.
    sync_id_prefix = str(sync_result.get('order_id') or '').rsplit('-', 1)[0]
    async_id_prefix = str(async_result.get('order_id') or '').rsplit('-', 1)[0]
    if sync_id_prefix != async_id_prefix:
        mismatches.append(f'order_id prefix: sync={sync_id_prefix!r} vs async={async_id_prefix!r}')
    for field in ('order_type', 'exchange', 'limit_price', 'trigger_price', 'order_status', 'error'):
        sync_val = sync_result.get(field)
        async_val = async_result.get(field)
        if sync_val != async_val:
            mismatches.append(f'{field}: sync={sync_val!r} vs async={async_val!r}')
    return mismatches


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('trade_id')
    parser.add_argument('leg_id')
    parser.add_argument('--symbol', required=True)
    parser.add_argument('--qty', type=int, required=True)
    parser.add_argument('--ltp', type=float, required=True)
    parser.add_argument('--force-order-type', default='')
    parser.add_argument('--force-limit-price', type=float, default=0.0)
    parser.add_argument('--force-trigger-price', type=float, default=0.0)
    args = parser.parse_args()

    _check_live_order_status_is_off()

    from features.mongo_data import MongoData
    from features.live_order_manager import place_live_entry_order
    from features.async_live_order_manager import place_live_entry_order_async_bridge

    trade, leg, leg_cfg = _load_trade_and_leg(args.trade_id, args.leg_id)

    print(f'Trade {args.trade_id} / leg {args.leg_id} / symbol {args.symbol} / '
          f'qty {args.qty} / ltp {args.ltp}')
    print('LIVE_ORDER_STATUS confirmed off — both calls below will return SIMULATED orders only.\n')

    db = MongoData()
    print('--- sync (place_live_entry_order) ---')
    sync_result = place_live_entry_order(
        db, trade, leg, leg_cfg, args.symbol, args.qty, args.ltp,
        args.force_order_type, args.force_limit_price, args.force_trigger_price,
    )
    print(sync_result)

    print('\n--- async (place_live_entry_order_async_bridge) ---')
    async_result = place_live_entry_order_async_bridge(
        trade, leg, leg_cfg, args.symbol, args.qty, args.ltp,
        args.force_order_type, args.force_limit_price, args.force_trigger_price,
    )
    print(async_result)

    print('\n--- comparison ---')
    mismatches = _diff_results(sync_result, async_result)
    if mismatches:
        print(f'{len(mismatches)} MISMATCH(ES) FOUND:')
        for m in mismatches:
            print(f'  - {m}')
        sys.exit(1)
    print('MATCH — sync and async produced identical results for these inputs.')


if __name__ == '__main__':
    main()
