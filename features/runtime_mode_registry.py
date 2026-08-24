"""
runtime_mode_registry.py
────────────────────────
Shared in-memory registry for active live/fast-forward strategy snapshots.

Why this exists
───────────────
- The monitor/supervisor refreshes active strategies from DB.
- The broker tick dispatcher can cheaply decide which mode queues need work.
- Live stays highest priority because we avoid dispatching unnecessary work.

Scoped by market (`"nse"` / `"crypto"`)
────────────────────────────────────────
NSE and crypto each have their own independently start/stop-able monitor
supervisor (see live_fast_monitor.py) — this registry mirrors that with one
enabled flag + one records-by-mode snapshot PER scope, so stopping NSE's
monitor can never wipe or gate off crypto's tick dispatch, and vice versa.
Every call site already knows which market it's in (a Kite/Dhan tick source
is obviously "nse", Delta is obviously "crypto"), so `scope` is a required
argument everywhere, not a guessed default.
"""

from __future__ import annotations

from threading import Lock
from typing import Any

SCOPES = ('nse', 'crypto')
MODES = ('live', 'fast-forward', 'forward-test')


def _empty_records_by_mode() -> dict[str, list[dict[str, Any]]]:
    return {mode: [] for mode in MODES}


class _RuntimeModeRegistry:
    def __init__(self) -> None:
        self._lock = Lock()
        self._enabled: dict[str, bool] = {scope: False for scope in SCOPES}
        self._last_refresh_at: dict[str, str] = {scope: '' for scope in SCOPES}
        self._records_by_mode: dict[str, dict[str, list[dict[str, Any]]]] = {
            scope: _empty_records_by_mode() for scope in SCOPES
        }

    def enable(self, scope: str) -> None:
        with self._lock:
            self._enabled[scope] = True

    def disable(self, scope: str) -> None:
        with self._lock:
            self._enabled[scope] = False
            self._last_refresh_at[scope] = ''
            self._records_by_mode[scope] = _empty_records_by_mode()

    def is_enabled(self, scope: str) -> bool:
        with self._lock:
            return bool(self._enabled.get(scope, False))

    def update(self, *, scope: str, records_by_mode: dict[str, list[dict[str, Any]]], refreshed_at: str) -> None:
        normalized = {mode: list(records_by_mode.get(mode) or []) for mode in MODES}
        with self._lock:
            self._records_by_mode[scope] = normalized
            self._last_refresh_at[scope] = str(refreshed_at or '').strip()
            self._enabled[scope] = True

    def has_active_mode(self, activation_mode: str, scope: str) -> bool:
        normalized_mode = str(activation_mode or '').strip()
        with self._lock:
            if not self._enabled.get(scope, False):
                return False
            return bool(self._records_by_mode.get(scope, {}).get(normalized_mode) or [])

    def snapshot(self, scope: str) -> dict[str, Any]:
        with self._lock:
            records_by_mode = {
                mode: [dict(item) for item in (self._records_by_mode.get(scope, {}).get(mode) or [])]
                for mode in MODES
            }
            return {
                'enabled': self._enabled.get(scope, False),
                'last_refresh_at': self._last_refresh_at.get(scope, ''),
                'records_by_mode': records_by_mode,
                'counts': {
                    mode: len(records)
                    for mode, records in records_by_mode.items()
                },
            }


runtime_mode_registry = _RuntimeModeRegistry()

