from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, Field

from src.execution.position import ExitReason, TradeResult

logger = logging.getLogger(__name__)


class TradeStatistics(BaseModel):
    total_trades: int = 0
    winning_trades: int = 0
    losing_trades: int = 0
    breakeven_trades: int = 0
    win_rate_pct: Decimal = Field(default=Decimal("0"))
    total_pnl_usdc: Decimal = Field(default=Decimal("0"))
    avg_pnl_pct: Decimal = Field(default=Decimal("0"))
    best_trade_pnl_usdc: Decimal | None = None
    worst_trade_pnl_usdc: Decimal | None = None
    trailing_stop_exits: int = 0
    stop_loss_exits: int = 0
    by_symbol: dict[str, int] = Field(default_factory=dict)


class TradeHistoryFile(BaseModel):
    version: int = 1
    trades: list[TradeResult] = Field(default_factory=list)


class TradeStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = asyncio.Lock()
        self._trades: list[TradeResult] = []

    async def load(self) -> None:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            await self._write_file(TradeHistoryFile())
            logger.info("Created empty trade history at %s", self.path)
            return

        def _read() -> tuple[TradeHistoryFile, bool]:
            raw = self.path.read_text(encoding="utf-8")
            if not raw.strip():
                return TradeHistoryFile(), True
            return TradeHistoryFile.model_validate_json(raw), False

        history, rewrite_empty = await asyncio.to_thread(_read)
        self._trades = history.trades
        if rewrite_empty:
            await self._write_file(TradeHistoryFile())
        logger.info("Loaded %d trades from %s", len(self._trades), self.path)

    async def append(self, trade: TradeResult) -> None:
        async with self._lock:
            self._trades.append(trade)
            await self._write_file(TradeHistoryFile(trades=self._trades))

    async def _write_file(self, history: TradeHistoryFile) -> None:
        def _write() -> None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(history.model_dump_json(indent=2), encoding="utf-8")

        await asyncio.to_thread(_write)

    def list_trades(self, limit: int = 10) -> list[TradeResult]:
        if limit <= 0:
            return list(self._trades)
        return self._trades[-limit:]

    def compute_statistics(self) -> TradeStatistics:
        if not self._trades:
            return TradeStatistics()

        wins = 0
        losses = 0
        breakeven = 0
        total_pnl = Decimal("0")
        pnl_sum_pct = Decimal("0")
        best: Decimal | None = None
        worst: Decimal | None = None
        trailing = 0
        stop_loss = 0
        by_symbol: dict[str, int] = {}

        for trade in self._trades:
            pnl = trade.realized_pnl
            total_pnl += pnl
            pnl_sum_pct += trade.realized_pnl_pct
            if pnl > 0:
                wins += 1
            elif pnl < 0:
                losses += 1
            else:
                breakeven += 1
            if best is None or pnl > best:
                best = pnl
            if worst is None or pnl < worst:
                worst = pnl
            if trade.exit_reason == ExitReason.TRAILING_STOP:
                trailing += 1
            elif trade.exit_reason == ExitReason.STOP_LOSS:
                stop_loss += 1
            by_symbol[trade.symbol] = by_symbol.get(trade.symbol, 0) + 1

        total = len(self._trades)
        decisive = wins + losses
        win_rate = (Decimal(wins) / Decimal(decisive) * Decimal("100")) if decisive > 0 else Decimal("0")
        avg_pct = pnl_sum_pct / Decimal(total)

        return TradeStatistics(
            total_trades=total,
            winning_trades=wins,
            losing_trades=losses,
            breakeven_trades=breakeven,
            win_rate_pct=win_rate.quantize(Decimal("0.01")),
            total_pnl_usdc=total_pnl.quantize(Decimal("0.0001")),
            avg_pnl_pct=avg_pct.quantize(Decimal("0.01")),
            best_trade_pnl_usdc=best,
            worst_trade_pnl_usdc=worst,
            trailing_stop_exits=trailing,
            stop_loss_exits=stop_loss,
            by_symbol=by_symbol,
        )


def build_trade_result(
    *,
    symbol: str,
    amount: Decimal,
    entry_price: Decimal,
    exit_price: Decimal,
    highest_price: Decimal,
    exit_reason: ExitReason,
    dry_run: bool,
    opened_at: datetime,
    taker_fee_bps: Decimal = Decimal("10"),
) -> TradeResult:
    # Net PnL: spot round-trip pays a taker fee on both the buy and the sell leg.
    # Reporting gross PnL understates losses by roughly 2x the per-side fee.
    fee_ratio = taker_fee_bps / Decimal("10000")
    gross_pnl = (exit_price - entry_price) * amount
    entry_fee = entry_price * amount * fee_ratio
    exit_fee = exit_price * amount * fee_ratio
    realized_pnl = gross_pnl - entry_fee - exit_fee
    cost_basis = entry_price * amount * (Decimal("1") + fee_ratio)
    realized_pnl_pct = (realized_pnl / cost_basis) * Decimal("100") if cost_basis > 0 else Decimal("0")
    return TradeResult(
        trade_id=str(uuid.uuid4()),
        symbol=symbol,
        amount=amount,
        entry_price=entry_price,
        exit_price=exit_price,
        highest_price=highest_price,
        realized_pnl=realized_pnl,
        realized_pnl_pct=realized_pnl_pct,
        exit_reason=exit_reason,
        dry_run=dry_run,
        opened_at=opened_at,
        closed_at=datetime.now(timezone.utc),
    )


def format_statistics_message(stats: TradeStatistics) -> str:
    if stats.total_trades == 0:
        return "📊 <b>Trade Statistics</b>\nNo closed trades yet."

    lines = [
        "📊 <b>Trade Statistics</b>",
        f"Total trades: {stats.total_trades}",
        f"Winning: {stats.winning_trades} | Losing: {stats.losing_trades} | Breakeven: {stats.breakeven_trades}",
        f"Win rate: {stats.win_rate_pct}%",
        f"Total PnL: {stats.total_pnl_usdc} USDC",
        f"Average return: {stats.avg_pnl_pct}%",
    ]
    if stats.best_trade_pnl_usdc is not None:
        lines.append(f"Best trade: {stats.best_trade_pnl_usdc} USDC")
    if stats.worst_trade_pnl_usdc is not None:
        lines.append(f"Worst trade: {stats.worst_trade_pnl_usdc} USDC")
    lines.append(f"Exits: Trailing {stats.trailing_stop_exits} | Stop {stats.stop_loss_exits}")
    if stats.by_symbol:
        symbol_lines = ", ".join(f"{sym} ({cnt})" for sym, cnt in sorted(stats.by_symbol.items()))
        lines.append(f"Symbols: {symbol_lines}")
    return "\n".join(lines)


def format_trades_message(trades: list[TradeResult], limit: int) -> str:
    if not trades:
        return f"📋 <b>Last {limit} Trades</b>\nNo records found."

    lines = [f"📋 <b>Last {min(len(trades), limit)} Trades</b>"]
    for trade in reversed(trades):
        icon = "🟢" if trade.realized_pnl > 0 else "🔴" if trade.realized_pnl < 0 else "⚪"
        mode = "DRY" if trade.dry_run else "LIVE"
        closed = trade.closed_at.strftime("%Y-%m-%d %H:%M UTC")
        lines.append(
            f"{icon} <b>{trade.symbol}</b> [{mode}] {closed}\n"
            f"  Entry {trade.entry_price:.2f} → Exit {trade.exit_price:.2f} | "
            f"{trade.realized_pnl:.4f} USDC ({trade.realized_pnl_pct:.2f}%) | {trade.exit_reason.value}"
        )
    return "\n".join(lines)


def format_help_message() -> str:
    return (
        "🤖 <b>Telegram Commands</b>\n"
        "/stats — Win rate and PnL summary\n"
        "/trades — Last 10 closed trades\n"
        "/positions — List active open positions\n"
        "/help — This message\n"
        "/kill or /stop — Lock entries (kill switch)\n"
        "/unlock — Unlock kill switch and resume BUY signals"
    )
