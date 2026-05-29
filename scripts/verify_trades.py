#!/usr/bin/env python3
"""
Standalone Binance trade verification utility.

Reads project .env (BINANCE_API_KEY, BINANCE_API_SECRET, BOT_SYMBOLS, BINANCE_TESTNET),
fetches recent account trades from Binance via ccxt, and prints a formatted table.

Does not import or modify any bot modules (main.py, src/*).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
import sys
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import ccxt.async_support as ccxt

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"
DEFAULT_LOOKBACK_DAYS = 7
TRADE_TABLE_HEADERS = ["Time (UTC)", "Symbol", "Side", "Price", "Amount", "Cost", "Fee", "Realized PnL"]


@dataclass(frozen=True)
class EnvConfig:
    api_key: str
    api_secret: str
    symbols: tuple[str, ...]
    testnet: bool


@dataclass(frozen=True)
class TradeRow:
    timestamp: datetime
    symbol: str
    side: str
    price: Decimal
    amount: Decimal
    cost: Decimal
    fee: str
    realized_pnl: str


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def load_config(env_path: Path) -> EnvConfig:
    load_dotenv(env_path)

    api_key = os.getenv("BINANCE_API_KEY", "").strip()
    api_secret = os.getenv("BINANCE_API_SECRET", "").strip()
    if not api_key or not api_secret:
        raise SystemExit(
            "Missing BINANCE_API_KEY or BINANCE_API_SECRET. "
            f"Set them in {env_path} before running this script."
        )

    raw_symbols = os.getenv("BOT_SYMBOLS", "").strip()
    if not raw_symbols:
        raise SystemExit(
            f"BOT_SYMBOLS is required in {env_path} (comma-separated pairs, e.g. SOL/USDC,NEAR/USDC)."
        )
    symbols = tuple(symbol.strip() for symbol in raw_symbols.split(",") if symbol.strip())
    if not symbols:
        raise SystemExit("BOT_SYMBOLS must contain at least one trading pair.")

    testnet = parse_bool(os.getenv("BINANCE_TESTNET"), default=False)
    return EnvConfig(api_key=api_key, api_secret=api_secret, symbols=symbols, testnet=testnet)


def decimal_from(value: object, default: str = "0") -> Decimal:
    if value is None:
        return Decimal(default)
    return Decimal(str(value))


def format_fee(trade: dict) -> str:
    fee = trade.get("fee")
    if not isinstance(fee, dict):
        return "-"
    cost = fee.get("cost")
    currency = fee.get("currency")
    if cost is None:
        return "-"
    if currency:
        return f"{cost} {currency}"
    return str(cost)


class FifoInventory:
    def __init__(self) -> None:
        self._lots: deque[tuple[Decimal, Decimal]] = deque()

    def process_buy(self, amount: Decimal, price: Decimal) -> None:
        if amount > 0:
            self._lots.append((amount, price))

    def process_sell(self, amount: Decimal, price: Decimal) -> Decimal | None:
        if amount <= 0:
            return None
        remaining = amount
        pnl = Decimal("0")
        matched = Decimal("0")
        while remaining > 0 and self._lots:
            lot_amount, lot_price = self._lots[0]
            take = min(remaining, lot_amount)
            pnl += take * (price - lot_price)
            matched += take
            remaining -= take
            lot_amount -= take
            if lot_amount <= 0:
                self._lots.popleft()
            else:
                self._lots[0] = (lot_amount, lot_price)
        if matched <= 0:
            return None
        return pnl


def compute_realized_pnl(trades: list[dict]) -> dict[str, str | Decimal]:
    by_symbol: dict[str, list[dict]] = {}
    for trade in trades:
        symbol = str(trade.get("symbol", ""))
        by_symbol.setdefault(symbol, []).append(trade)

    realized: dict[str, str | Decimal] = {}
    for symbol, symbol_trades in by_symbol.items():
        inventory = FifoInventory()
        sorted_trades = sorted(symbol_trades, key=lambda item: item.get("timestamp") or 0)
        for trade in sorted_trades:
            trade_id = str(trade.get("id", ""))
            side = str(trade.get("side", "")).lower()
            amount = decimal_from(trade.get("amount"))
            price = decimal_from(trade.get("price"))
            if side == "buy":
                inventory.process_buy(amount, price)
                realized[trade_id] = "-"
            elif side == "sell":
                pnl = inventory.process_sell(amount, price)
                realized[trade_id] = pnl if pnl is not None else "n/a"
            else:
                realized[trade_id] = "-"
    return realized


def build_rows(trades: list[dict]) -> list[TradeRow]:
    pnl_by_id = compute_realized_pnl(trades)
    rows: list[TradeRow] = []
    for trade in sorted(trades, key=lambda item: item.get("timestamp") or 0, reverse=True):
        ts_ms = trade.get("timestamp")
        timestamp = (
            datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            if ts_ms is not None
            else datetime.now(timezone.utc)
        )
        trade_id = str(trade.get("id", ""))
        pnl_value = pnl_by_id.get(trade_id, "-")
        if isinstance(pnl_value, Decimal):
            pnl_text = f"{pnl_value:.4f}"
        else:
            pnl_text = str(pnl_value)

        rows.append(
            TradeRow(
                timestamp=timestamp,
                symbol=str(trade.get("symbol", "")),
                side=str(trade.get("side", "")).upper(),
                price=decimal_from(trade.get("price")),
                amount=decimal_from(trade.get("amount")),
                cost=decimal_from(trade.get("cost")),
                fee=format_fee(trade),
                realized_pnl=pnl_text,
            )
        )
    return rows


async def create_exchange(config: EnvConfig) -> ccxt.binance:
    exchange = ccxt.binance(
        {
            "apiKey": config.api_key,
            "secret": config.api_secret,
            "enableRateLimit": True,
            "options": {
                "defaultType": "spot",
                "recvWindow": 10000,
                "adjustForTimeDifference": True,
            },
        }
    )
    if config.testnet and hasattr(exchange, "set_sandbox_mode"):
        exchange.set_sandbox_mode(True)
    await exchange.load_time_difference()
    await exchange.load_markets()
    return exchange


async def fetch_symbol_trades(
    exchange: ccxt.binance,
    symbol: str,
    since_ms: int,
) -> list[dict]:
    trades: list[dict] = []
    cursor = since_ms
    while True:
        batch = await exchange.fetch_my_trades(symbol, since=cursor, limit=1000)
        if not batch:
            break
        trades.extend(batch)
        last_ts = batch[-1].get("timestamp")
        if last_ts is None:
            break
        next_cursor = int(last_ts) + 1
        if next_cursor <= cursor or len(batch) < 1000:
            break
        cursor = next_cursor
    return trades


async def fetch_all_trades(config: EnvConfig, since_ms: int) -> list[dict]:
    exchange = await create_exchange(config)
    try:
        results = await asyncio.gather(
            *(fetch_symbol_trades(exchange, symbol, since_ms) for symbol in config.symbols),
            return_exceptions=True,
        )
    finally:
        await exchange.close()

    all_trades: list[dict] = []
    for symbol, result in zip(config.symbols, results, strict=True):
        if isinstance(result, Exception):
            print(f"Warning: failed to fetch trades for {symbol}: {result}", file=sys.stderr)
            continue
        all_trades.extend(result)
    return all_trades


def trade_row_to_cells(row: TradeRow) -> list[str]:
    return [
        row.timestamp.strftime("%Y-%m-%d %H:%M:%S"),
        row.symbol,
        row.side,
        f"{row.price:.8f}".rstrip("0").rstrip("."),
        f"{row.amount:.8f}".rstrip("0").rstrip("."),
        f"{row.cost:.4f}",
        row.fee,
        row.realized_pnl,
    ]


def export_csv(rows: list[TradeRow], filename: str) -> None:
    with Path(filename).open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(TRADE_TABLE_HEADERS)
        writer.writerows(trade_row_to_cells(row) for row in rows)


def render_table(rows: list[TradeRow]) -> str:
    data = [trade_row_to_cells(row) for row in rows]

    try:
        from tabulate import tabulate

        return tabulate(data, headers=TRADE_TABLE_HEADERS, tablefmt="github")
    except ImportError:
        pass

    try:
        from rich.console import Console
        from rich.table import Table

        table = Table(show_header=True, header_style="bold")
        for header in TRADE_TABLE_HEADERS:
            table.add_column(header)
        for row in data:
            table.add_row(*row)
        console = Console()
        with console.capture() as capture:
            console.print(table)
        return capture.get()
    except ImportError:
        pass

    widths = [len(header) for header in TRADE_TABLE_HEADERS]
    for row in data:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))

    def fmt_row(cells: list[str]) -> str:
        return "  ".join(cell.ljust(widths[index]) for index, cell in enumerate(cells))

    lines = [fmt_row(TRADE_TABLE_HEADERS), fmt_row(["-" * width for width in widths])]
    lines.extend(fmt_row(row) for row in data)
    return "\n".join(lines)


def print_summary(rows: list[TradeRow], lookback_days: int, testnet: bool) -> None:
    mode = "testnet" if testnet else "live"
    print(f"\nFetched {len(rows)} trade(s) from the last {lookback_days} day(s) [{mode}].")
    if not rows:
        return

    buys = sum(1 for row in rows if row.side == "BUY")
    sells = sum(1 for row in rows if row.side == "SELL")
    realized_values = [
        Decimal(row.realized_pnl)
        for row in rows
        if row.realized_pnl not in {"-", "n/a"}
    ]
    total_realized = sum(realized_values, Decimal("0"))
    print(f"Breakdown: {buys} buy fill(s), {sells} sell fill(s).")
    if realized_values:
        print(
            "Estimated realized PnL on sell fills (FIFO within lookback window): "
            f"{total_realized:.4f} USDC"
        )
        print("Note: buys before the lookback window can make sell PnL approximate.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify recent Binance account trades for BOT_SYMBOLS from .env."
    )
    parser.add_argument(
        "--env",
        type=Path,
        default=DEFAULT_ENV_PATH,
        help=f"Path to .env file (default: {DEFAULT_ENV_PATH})",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_LOOKBACK_DAYS,
        help=f"Lookback window in days (default: {DEFAULT_LOOKBACK_DAYS})",
    )
    parser.add_argument(
        "--csv",
        metavar="FILENAME",
        help="Export fetched trades to a CSV file (e.g. trades.csv)",
    )
    return parser.parse_args()


async def async_main() -> int:
    args = parse_args()
    if args.days <= 0:
        raise SystemExit("--days must be a positive integer.")

    config = load_config(args.env)
    since = datetime.now(timezone.utc) - timedelta(days=args.days)
    since_ms = int(since.timestamp() * 1000)

    print(f"Symbols: {', '.join(config.symbols)}")
    print(f"Window : {since.strftime('%Y-%m-%d %H:%M:%S')} UTC -> now")

    trades = await fetch_all_trades(config, since_ms)
    rows = build_rows(trades)

    if rows:
        print("\n" + render_table(rows))
    else:
        print("\nNo trades found in the selected window.")

    print_summary(rows, args.days, config.testnet)

    if args.csv:
        export_csv(rows, args.csv)
        print(f"Successfully exported data to {args.csv}")

    return 0


def main() -> None:
    try:
        raise SystemExit(asyncio.run(async_main()))
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        raise SystemExit(130) from None


if __name__ == "__main__":
    main()
