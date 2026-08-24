"""
shard_config.py
────────────────
Shard-safety primitive for running multiple algo.trade processes.

This does NOT implement horizontal scaling by itself — there is no routing
layer, no multi-instance deploy config, no fix for the hardcoded single-origin
OAuth/postback URLs or the frontend's single API base. Those are infra/ops
decisions that need to be made before multiple processes can actually be
routed to correctly (see the plan doc for the full picture).

What this DOES do: makes it safe, at the code level, to run more than one
algo.trade process at all. Without this, every process's monitor loops
(LiveEntryMonitor, LiveExitMonitor, LegRangeMonitor, the live+fast-forward
supervisor) load and act on EVERY user's trades — running N processes would
mean N-way duplicate order placement for every trade. owns_user() gives each
process a deterministic, stable partition of users so only one process ever
acts on a given user's trades.

Configured via two env vars, read once at import:
  SHARD_ID    — this process's shard index (default 0)
  SHARD_COUNT — total number of shards (default 1)

With the default SHARD_COUNT=1, owns_user() always returns True — today's
single-process deployment is completely unaffected unless these are set.

Uses hashlib (not Python's built-in hash()) because str hashing is
randomized per-process via PYTHONHASHSEED by default — the same user_id
would map to a different shard on every restart with the built-in hash,
which defeats the entire point of a stable partition.
"""

from __future__ import annotations

import hashlib
import logging
import os

log = logging.getLogger(__name__)


def _read_int_env(name: str, default: int) -> int:
    raw = str(os.getenv(name) or '').strip()
    if not raw:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except ValueError:
        log.warning('[shard_config] invalid %s=%r, using default %d', name, raw, default)
        return default


SHARD_COUNT: int = _read_int_env('SHARD_COUNT', 1)
SHARD_ID: int = _read_int_env('SHARD_ID', 0) % SHARD_COUNT

if SHARD_COUNT > 1:
    log.info('[shard_config] sharding active: SHARD_ID=%d SHARD_COUNT=%d', SHARD_ID, SHARD_COUNT)


def shard_for_user(user_id: str) -> int:
    """Deterministic, stable-across-restarts shard index for a user_id."""
    normalized = str(user_id or '').strip()
    if not normalized:
        return 0
    digest = hashlib.md5(normalized.encode('utf-8')).hexdigest()
    return int(digest, 16) % SHARD_COUNT


def owns_user(user_id: str) -> bool:
    """True if THIS process (SHARD_ID) is responsible for user_id.

    Always True when SHARD_COUNT == 1 (the default, unconfigured case) — a
    single-process deployment sees every user, exactly as before this file
    existed. Only meaningfully partitions once SHARD_COUNT is explicitly
    configured to more than 1 (a deployment decision, not a code one).
    """
    if SHARD_COUNT <= 1:
        return True
    return shard_for_user(user_id) == SHARD_ID
