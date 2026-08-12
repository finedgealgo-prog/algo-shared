"""
daily_active_tokens_refresh.py
--------------------------------
Cron entry point: refresh active_option_tokens (indices/commodities/F&O
stocks) from the broker's instrument master via GET /algo/get_active_tokens/ALL,
then restart algo-websocket.service so its chain-feed subscriptions pick up
the fresh token set at market open, instead of drifting on whatever tokens
it happened to warm-start with. Trading days only (weekday, not in
market_holidays) — see algo.scanner/scanner/live_chain_snapshot_collector.py
for the same weekday+holiday check pattern used elsewhere.

Runs via root's crontab at 09:00 IST (03:30 UTC), Mon-Fri:
    30 3 * * 1-5 /app/algo-backend/algo.trade/venv/bin/python /app/algo-backend/shared/daily_active_tokens_refresh.py >> /var/log/daily-active-tokens-refresh.log 2>&1
"""

from __future__ import annotations

import subprocess
import sys
from datetime import date

from pymongo import MongoClient

MONGO_URI = "mongodb://admin:finedgealgo0210@localhost:27017/?authSource=admin"
TOKENS_URL = "http://127.0.0.1:8000/algo/get_active_tokens/ALL"
LOG = "[daily-active-tokens-refresh]"


def is_trading_day(today: date) -> bool:
    if today.weekday() >= 5:  # Saturday=5, Sunday=6
        return False
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        holiday = client["stock_data"]["market_holidays"].find_one({"date": today.isoformat()})
        return holiday is None
    finally:
        client.close()


def main() -> int:
    today = date.today()

    if not is_trading_day(today):
        print(f"{LOG} {today.isoformat()} is not a trading day — skipping.")
        return 0

    print(f"{LOG} {today.isoformat()} trading day — refreshing active tokens from {TOKENS_URL}")
    result = subprocess.run(
        ["curl", "-sf", "--max-time", "180", TOKENS_URL],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"{LOG} token refresh FAILED (curl exit={result.returncode}): {result.stderr.strip()}")
        print(f"{LOG} skipping algo-websocket restart since the refresh did not succeed.")
        return 1

    print(f"{LOG} token refresh completed: {result.stdout.strip()[:1000]}")

    restart = subprocess.run(["systemctl", "restart", "algo-websocket.service"])
    if restart.returncode != 0:
        print(f"{LOG} algo-websocket restart FAILED (exit={restart.returncode})")
        return 1

    print(f"{LOG} algo-websocket restarted successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
