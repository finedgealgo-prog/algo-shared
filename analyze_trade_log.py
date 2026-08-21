"""
Flexible trade-log analyzer for strategy reconstruction work.

Usage:
    python3 shared/analyze_trade_log.py --input /path/to/trades.csv
    python3 shared/analyze_trade_log.py --input /path/to/trades.xlsx --spot /path/to/spot.csv

The script accepts messy broker/export column names, normalizes them into a
common schema, then produces:
  - a normalized CSV
  - a machine-readable JSON summary
  - a short console report for quick inspection
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from statistics import median
from typing import Any

from openpyxl import load_workbook


FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "trade_date": (
        "trade_date",
        "date",
        "entry_date",
        "traded_date",
        "order_date",
    ),
    "entry_time": (
        "entry_time",
        "entry_timestamp",
        "entry_datetime",
        "buy_time",
        "sell_time",
        "time",
        "timestamp",
        "order_time",
        "entry ts",
    ),
    "exit_time": (
        "exit_time",
        "exit_timestamp",
        "exit_datetime",
        "squareoff_time",
        "close_time",
        "exit ts",
    ),
    "symbol": (
        "symbol",
        "tradingsymbol",
        "trading_symbol",
        "instrument",
        "contract",
        "name",
    ),
    "underlying": (
        "underlying",
        "index",
        "root",
        "base_symbol",
    ),
    "expiry": (
        "expiry",
        "expiry_date",
        "exp_date",
    ),
    "strike": (
        "strike",
        "strike_price",
        "option_strike",
    ),
    "option_type": (
        "option_type",
        "otype",
        "opt_type",
        "cepe",
        "cp",
        "right",
    ),
    "side": (
        "side",
        "transaction_type",
        "trade_type",
        "buy_sell",
        "action",
        "position_type",
    ),
    "quantity": (
        "qty",
        "quantity",
        "filled_qty",
        "lot_qty",
        "lots",
    ),
    "entry_price": (
        "entry_price",
        "buy_price",
        "sell_price",
        "avg_entry_price",
        "average_price",
        "price",
    ),
    "exit_price": (
        "exit_price",
        "squareoff_price",
        "close_price",
        "avg_exit_price",
    ),
    "pnl": (
        "pnl",
        "profit_loss",
        "profit/loss",
        "net_pnl",
        "mtm",
        "realized_pnl",
    ),
    "status": (
        "status",
        "exit_reason",
        "remark",
        "remarks",
        "tag",
        "result",
    ),
    "spot_entry": (
        "spot_entry",
        "spot_price",
        "index_spot",
        "underlying_price",
        "ltp_underlying",
    ),
}

UNDERLYING_STEPS = {
    "NIFTY": 50,
    "BANKNIFTY": 100,
    "FINNIFTY": 50,
    "MIDCPNIFTY": 25,
    "SENSEX": 100,
}

DATETIME_PATTERNS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%d-%m-%Y %H:%M:%S",
    "%d-%m-%Y %H:%M",
    "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
)

DATE_PATTERNS = (
    "%Y-%m-%d",
    "%d-%m-%Y",
    "%d/%m/%Y",
    "%Y/%m/%d",
)

TIME_PATTERNS = (
    "%H:%M:%S",
    "%H:%M",
    "%I:%M:%S %p",
    "%I:%M %p",
)

SYMBOL_PATTERN = re.compile(
    r"(?P<underlying>BANKNIFTY|MIDCPNIFTY|FINNIFTY|NIFTY|SENSEX)"
    r".*?(?P<strike>\d{4,6})\s*(?P<option_type>CE|PE)",
    re.IGNORECASE,
)


@dataclass
class NormalizedTrade:
    trade_date: str
    entry_time: str
    exit_time: str
    symbol: str
    underlying: str
    expiry: str
    strike: int | None
    option_type: str
    side: str
    quantity: float | None
    entry_price: float | None
    exit_price: float | None
    pnl: float | None
    status: str
    spot_entry: float | None
    holding_minutes: float | None
    strike_offset_points: float | None
    strike_offset_steps: float | None
    atm_reference: float | None


def _clean_header(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = text.replace("\n", " ")
    return re.sub(r"[^a-z0-9]+", "_", text).strip("_")


def _read_rows(path: Path) -> tuple[list[dict[str, Any]], list[str]]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open("r", newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            rows = list(reader)
            return rows, list(reader.fieldnames or [])
    if suffix in {".xlsx", ".xlsm"}:
        workbook = load_workbook(path, read_only=True, data_only=True)
        sheet = workbook.active
        values = list(sheet.iter_rows(values_only=True))
        if not values:
            return [], []
        headers = [str(v or "").strip() for v in values[0]]
        rows: list[dict[str, Any]] = []
        for row in values[1:]:
            rows.append({headers[i]: row[i] for i in range(len(headers))})
        return rows, headers
    raise ValueError(f"Unsupported input format: {path.suffix}")


def _pick_field(header_map: dict[str, str], aliases: tuple[str, ...]) -> str | None:
    for alias in aliases:
        key = _clean_header(alias)
        if key in header_map:
            return header_map[key]
    return None


def _parse_number(value: Any) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and math.isnan(value):
            return None
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    text = text.replace("₹", "")
    if text.startswith("(") and text.endswith(")"):
        text = f"-{text[1:-1]}"
    try:
        return float(text)
    except ValueError:
        return None


def _parse_date_bits(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    for pattern in DATE_PATTERNS:
        try:
            return datetime.strptime(text, pattern).date()
        except ValueError:
            continue
    return None


def _parse_time_bits(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    for pattern in DATETIME_PATTERNS:
        try:
            return datetime.strptime(text, pattern)
        except ValueError:
            continue
    parsed_date = _parse_date_bits(text)
    if parsed_date:
        return datetime.combine(parsed_date, datetime.min.time())
    for pattern in TIME_PATTERNS:
        try:
            parsed = datetime.strptime(text, pattern)
            return parsed
        except ValueError:
            continue
    return None


def _to_iso_date(value: Any, fallback_dt: datetime | None = None) -> str:
    parsed = _parse_date_bits(value)
    if parsed:
        return parsed.isoformat()
    if fallback_dt:
        return fallback_dt.date().isoformat()
    return ""


def _to_hhmmss(value: Any) -> tuple[str, datetime | None]:
    parsed = _parse_time_bits(value)
    if not parsed:
        return "", None
    return parsed.strftime("%H:%M:%S"), parsed


def _normalize_side(value: Any) -> str:
    text = str(value or "").strip().upper()
    if text in {"B", "BUY", "LONG"}:
        return "BUY"
    if text in {"S", "SELL", "SHORT"}:
        return "SELL"
    return text


def _normalize_option_type(value: Any) -> str:
    text = str(value or "").strip().upper()
    if text in {"CALL", "C"}:
        return "CE"
    if text in {"PUT", "P"}:
        return "PE"
    return text


def _infer_symbol_parts(symbol: str) -> dict[str, Any]:
    if not symbol:
        return {}
    match = SYMBOL_PATTERN.search(symbol.replace("-", "").replace("_", " "))
    if not match:
        return {}
    return {
        "underlying": match.group("underlying").upper(),
        "strike": int(match.group("strike")),
        "option_type": match.group("option_type").upper(),
    }


def _minute_bucket(hhmmss: str) -> str:
    if not hhmmss:
        return "unknown"
    return hhmmss[:5]


def _holding_minutes(entry_dt: datetime | None, exit_dt: datetime | None) -> float | None:
    if not entry_dt or not exit_dt:
        return None
    delta = exit_dt - entry_dt
    return round(delta.total_seconds() / 60.0, 2)


def _load_spot_map(path: Path) -> dict[str, float]:
    rows, headers = _read_rows(path)
    if not rows:
        return {}
    header_map = {_clean_header(h): h for h in headers}
    ts_field = _pick_field(header_map, ("timestamp", "datetime", "date_time", "time", "candle_time"))
    close_field = _pick_field(header_map, ("close", "ltp", "spot", "price"))
    date_field = _pick_field(header_map, ("date", "trade_date"))
    if not ts_field or not close_field:
        raise ValueError("Spot file needs timestamp/datetime and close columns.")

    spot_map: dict[str, float] = {}
    for row in rows:
        stamp_raw = row.get(ts_field)
        parsed = _parse_time_bits(stamp_raw)
        if parsed and parsed.year > 1900:
            key = parsed.strftime("%Y-%m-%d %H:%M")
        else:
            day = _to_iso_date(row.get(date_field)) if date_field else ""
            time_txt, _ = _to_hhmmss(stamp_raw)
            if not day or not time_txt:
                continue
            key = f"{day} {time_txt[:5]}"
        close_value = _parse_number(row.get(close_field))
        if close_value is not None:
            spot_map[key] = close_value
    return spot_map


def normalize_trades(input_path: Path, spot_path: Path | None = None) -> tuple[list[NormalizedTrade], dict[str, Any]]:
    rows, headers = _read_rows(input_path)
    header_map = {_clean_header(h): h for h in headers}

    selected_fields = {
        field: _pick_field(header_map, aliases)
        for field, aliases in FIELD_ALIASES.items()
    }

    spot_map = _load_spot_map(spot_path) if spot_path else {}
    normalized: list[NormalizedTrade] = []

    for row in rows:
        symbol = str(row.get(selected_fields["symbol"]) or "").strip()
        inferred = _infer_symbol_parts(symbol)

        entry_txt, entry_dt = _to_hhmmss(row.get(selected_fields["entry_time"]))
        exit_txt, exit_dt = _to_hhmmss(row.get(selected_fields["exit_time"]))

        trade_date = _to_iso_date(row.get(selected_fields["trade_date"]), entry_dt)
        if trade_date and entry_dt and entry_dt.year <= 1900:
            entry_dt = datetime.combine(datetime.fromisoformat(trade_date).date(), entry_dt.time())
        if trade_date and exit_dt and exit_dt.year <= 1900:
            exit_dt = datetime.combine(datetime.fromisoformat(trade_date).date(), exit_dt.time())

        underlying = str(row.get(selected_fields["underlying"]) or inferred.get("underlying") or "").upper()
        option_type = _normalize_option_type(row.get(selected_fields["option_type"]) or inferred.get("option_type") or "")
        strike = _parse_number(row.get(selected_fields["strike"]))
        if strike is None and inferred.get("strike") is not None:
            strike = float(inferred["strike"])
        strike_int = int(strike) if strike is not None else None

        spot_entry = _parse_number(row.get(selected_fields["spot_entry"]))
        if spot_entry is None and trade_date and entry_txt:
            spot_entry = spot_map.get(f"{trade_date} {entry_txt[:5]}")

        step = UNDERLYING_STEPS.get(underlying)
        atm_reference = None
        strike_offset_points = None
        strike_offset_steps = None
        if strike_int is not None and spot_entry is not None and step:
            atm_reference = round(round(spot_entry / step) * step, 2)
            strike_offset_points = round(strike_int - atm_reference, 2)
            strike_offset_steps = round(strike_offset_points / step, 2)

        normalized.append(
            NormalizedTrade(
                trade_date=trade_date,
                entry_time=entry_txt,
                exit_time=exit_txt,
                symbol=symbol,
                underlying=underlying,
                expiry=_to_iso_date(row.get(selected_fields["expiry"])),
                strike=strike_int,
                option_type=option_type,
                side=_normalize_side(row.get(selected_fields["side"])),
                quantity=_parse_number(row.get(selected_fields["quantity"])),
                entry_price=_parse_number(row.get(selected_fields["entry_price"])),
                exit_price=_parse_number(row.get(selected_fields["exit_price"])),
                pnl=_parse_number(row.get(selected_fields["pnl"])),
                status=str(row.get(selected_fields["status"]) or "").strip(),
                spot_entry=spot_entry,
                holding_minutes=_holding_minutes(entry_dt, exit_dt),
                strike_offset_points=strike_offset_points,
                strike_offset_steps=strike_offset_steps,
                atm_reference=atm_reference,
            )
        )

    metadata = {
        "input_path": str(input_path),
        "spot_path": str(spot_path) if spot_path else None,
        "source_columns": headers,
        "resolved_columns": selected_fields,
        "row_count": len(rows),
    }
    return normalized, metadata


def _top_counter(counter: Counter[str | int | float], limit: int = 10) -> list[dict[str, Any]]:
    return [{"value": key, "count": value} for key, value in counter.most_common(limit)]


def _stats(values: list[float]) -> dict[str, float] | dict[str, Any]:
    if not values:
        return {}
    return {
        "count": len(values),
        "min": round(min(values), 2),
        "median": round(median(values), 2),
        "mean": round(sum(values) / len(values), 2),
        "max": round(max(values), 2),
    }


def _weekday_breakdown(trades: list[NormalizedTrade]) -> list[dict[str, Any]]:
    counts: Counter[str] = Counter()
    for trade in trades:
        if not trade.trade_date:
            continue
        dt = datetime.fromisoformat(trade.trade_date)
        counts[dt.strftime("%A")] += 1
    weekday_order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    return [{"weekday": day, "count": counts.get(day, 0)} for day in weekday_order if counts.get(day, 0)]


def _infer_exit_reason(status: str, pnl: float | None, entry_price: float | None, exit_price: float | None) -> str:
    text = status.lower()
    if any(token in text for token in ("sl", "stop", "stoploss")):
        return "stop_loss"
    if any(token in text for token in ("tgt", "target", "tp")):
        return "target"
    if any(token in text for token in ("time", "eod", "square", "close")):
        return "time_exit"
    if pnl is not None and entry_price and exit_price:
        move_pct = abs((exit_price - entry_price) / entry_price) * 100 if entry_price else None
        if move_pct is not None and move_pct <= 3:
            return "small_move_exit"
    return "unknown"


def build_summary(trades: list[NormalizedTrade], metadata: dict[str, Any]) -> dict[str, Any]:
    entry_bucket_counter: Counter[str] = Counter()
    pair_bucket_counter: Counter[str] = Counter()
    strike_step_counter: Counter[float] = Counter()
    option_type_counter: Counter[str] = Counter()
    underlying_counter: Counter[str] = Counter()
    exit_reason_counter: Counter[str] = Counter()
    holding_values: list[float] = []
    pnl_values: list[float] = []

    for trade in trades:
        entry_bucket_counter[_minute_bucket(trade.entry_time)] += 1
        option_type_counter[trade.option_type or "unknown"] += 1
        underlying_counter[trade.underlying or "unknown"] += 1
        if trade.trade_date and trade.entry_time:
            pair_bucket_counter[f"{trade.trade_date} {trade.entry_time[:5]}"] += 1
        if trade.strike_offset_steps is not None:
            strike_step_counter[trade.strike_offset_steps] += 1
        exit_reason_counter[_infer_exit_reason(trade.status, trade.pnl, trade.entry_price, trade.exit_price)] += 1
        if trade.holding_minutes is not None:
            holding_values.append(trade.holding_minutes)
        if trade.pnl is not None:
            pnl_values.append(trade.pnl)

    paired_cycles = [count for _, count in pair_bucket_counter.items()]
    possible_multileg = sum(1 for count in paired_cycles if count >= 2)

    summary = {
        "metadata": metadata,
        "coverage": {
            "normalized_rows": len(trades),
            "rows_with_trade_date": sum(1 for t in trades if t.trade_date),
            "rows_with_entry_time": sum(1 for t in trades if t.entry_time),
            "rows_with_exit_time": sum(1 for t in trades if t.exit_time),
            "rows_with_symbol": sum(1 for t in trades if t.symbol),
            "rows_with_strike": sum(1 for t in trades if t.strike is not None),
            "rows_with_spot_entry": sum(1 for t in trades if t.spot_entry is not None),
            "rows_with_pnl": sum(1 for t in trades if t.pnl is not None),
        },
        "high_level": {
            "underlyings": _top_counter(underlying_counter),
            "option_types": _top_counter(option_type_counter),
            "entry_time_clusters": _top_counter(entry_bucket_counter),
            "strike_offset_steps": _top_counter(strike_step_counter),
            "exit_reason_heuristics": _top_counter(exit_reason_counter),
            "estimated_multi_leg_cycles": possible_multileg,
        },
        "stats": {
            "holding_minutes": _stats(holding_values),
            "pnl": _stats(pnl_values),
        },
        "weekday_breakdown": _weekday_breakdown(trades),
        "hypothesis_hints": {
            "dominant_entry_minute": entry_bucket_counter.most_common(1)[0][0] if entry_bucket_counter else None,
            "dominant_strike_offset_steps": strike_step_counter.most_common(1)[0][0] if strike_step_counter else None,
            "dominant_exit_style": exit_reason_counter.most_common(1)[0][0] if exit_reason_counter else None,
        },
    }
    return summary


def _write_normalized_csv(path: Path, trades: list[NormalizedTrade]) -> None:
    fieldnames = list(NormalizedTrade.__dataclass_fields__.keys())
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for trade in trades:
            writer.writerow(trade.__dict__)


def _print_console_summary(summary: dict[str, Any]) -> None:
    coverage = summary["coverage"]
    hints = summary["hypothesis_hints"]
    holding = summary["stats"]["holding_minutes"]
    pnl = summary["stats"]["pnl"]
    print("Trade log analysis")
    print("==================")
    print(f"Rows normalized        : {coverage['normalized_rows']}")
    print(f"Rows with spot overlay : {coverage['rows_with_spot_entry']}")
    print(f"Dominant entry minute  : {hints.get('dominant_entry_minute') or 'n/a'}")
    print(f"Dominant strike offset : {hints.get('dominant_strike_offset_steps') or 'n/a'} step(s)")
    print(f"Dominant exit style    : {hints.get('dominant_exit_style') or 'n/a'}")
    if holding:
        print(
            "Holding minutes stats  : "
            f"min={holding['min']} median={holding['median']} mean={holding['mean']} max={holding['max']}"
        )
    if pnl:
        print(
            "PnL stats             : "
            f"min={pnl['min']} median={pnl['median']} mean={pnl['mean']} max={pnl['max']}"
        )
    top_clusters = summary["high_level"]["entry_time_clusters"][:5]
    if top_clusters:
        print("Top entry clusters     : " + ", ".join(f"{row['value']} ({row['count']})" for row in top_clusters))


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyze option trade logs for strategy reconstruction.")
    parser.add_argument("--input", required=True, help="Trade log CSV/XLSX path")
    parser.add_argument("--spot", help="Optional spot OHLC CSV/XLSX path for ATM offset inference")
    parser.add_argument(
        "--output-dir",
        default="shared/reverse_engineering_output",
        help="Directory for normalized CSV and JSON summary",
    )
    args = parser.parse_args()

    input_path = Path(args.input).expanduser().resolve()
    spot_path = Path(args.spot).expanduser().resolve() if args.spot else None
    output_dir = Path(args.output_dir).expanduser().resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    trades, metadata = normalize_trades(input_path, spot_path)
    summary = build_summary(trades, metadata)

    stem = input_path.stem
    normalized_path = output_dir / f"{stem}.normalized.csv"
    summary_path = output_dir / f"{stem}.summary.json"

    _write_normalized_csv(normalized_path, trades)
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    _print_console_summary(summary)
    print(f"Normalized CSV         : {normalized_path}")
    print(f"Summary JSON           : {summary_path}")


if __name__ == "__main__":
    main()
