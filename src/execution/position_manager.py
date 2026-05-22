from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from src.core.config import BotSettings
from src.core.sanity_check import TelegramNotifier
from src.data.binance_ws import MarketSnapshot
from src.execution.open_position_store import OpenPositionStore
from src.execution.order_engine import OrderEngine, OrderRequest, OrderSide, OrderStatus
from src.execution.position import ExitReason, Position
from src.execution.trade_store import TradeStore, build_trade_result

logger = logging.getLogger(__name__)

_HIGHEST_PERSIST_DEBOUNCE_SECONDS = 5.0


def _format_open_duration(opened_at: datetime, now: datetime) -> str:
    delta = now - opened_at
    if delta.total_seconds() < 0:
        delta = timedelta(0)
    total_seconds = int(delta.total_seconds())
    days, remainder = divmod(total_seconds, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, seconds = divmod(remainder, 60)
    if days > 0:
        return f"{days}d {hours}h {minutes}m"
    if hours > 0:
        return f"{hours}h {minutes}m"
    if minutes > 0:
        return f"{minutes}m {seconds}s"
    return f"{seconds}s"


def format_close_notification_message(
    *,
    position: Position,
    executed_price: Decimal,
    effective_stop: Decimal,
    reason: ExitReason,
    realized_pnl: Decimal,
    realized_pnl_pct: Decimal,
    dry_run: bool,
) -> str:
    peak_gain_pct = (
        ((position.highest_price - position.entry_price) / position.entry_price) * Decimal("100")
        if position.entry_price > 0
        else Decimal("0")
    )
    left_on_table_pct = (
        ((position.highest_price - executed_price) / position.highest_price) * Decimal("100")
        if position.highest_price > 0
        else Decimal("0")
    )
    is_dry_run = "[SIMULATION] " if dry_run else ""
    pnl_icon = "🟢" if realized_pnl > 0 else "🔴" if realized_pnl < 0 else "⚪"
    reason_label = "TRAILING STOP" if reason == ExitReason.TRAILING_STOP else reason.value.upper()

    return (
        f"{pnl_icon} <b>{is_dry_run}POSITION CLOSED</b>\n"
        f"Symbol: {position.symbol}\n"
        f"Amount: {position.amount}\n"
        f"Entry: {position.entry_price:.4f} → Exit: {executed_price:.4f}\n"
        f"Peak (bid): {position.highest_price:.4f} (+{peak_gain_pct:.2f}% from entry)\n"
        f"Stop trigger: {effective_stop:.4f} | Reason: {reason_label}\n"
        f"Gave back from peak: {left_on_table_pct:.2f}%\n"
        f"PnL: {realized_pnl:.4f} USDT ({realized_pnl_pct:.2f}%)"
    )


def format_open_positions_message(positions: list[Position]) -> str:
    now = datetime.now(timezone.utc)
    if not positions:
        return "📂 <b>Open Positions</b>\nNo open positions right now."

    lines = ["📂 <b>Open Positions</b>", f"Total: {len(positions)}", ""]
    for position in sorted(positions, key=lambda item: item.symbol):
        duration = _format_open_duration(position.created_at, now)
        notional = position.amount * position.entry_price
        lines.append(
            f"• <b>{position.symbol}</b>\n"
            f"  Amount: {position.amount}\n"
            f"  Entry: {position.entry_price:.4f} | Peak: {position.highest_price:.4f}\n"
            f"  Approx. value: {notional:.2f} USDT\n"
            f"  Open for: {duration}"
        )
    return "\n".join(lines)


class PositionManager:
    def __init__(
        self,
        settings: BotSettings,
        order_engine: OrderEngine,
        trade_store: TradeStore,
        open_position_store: OpenPositionStore,
        notifier: TelegramNotifier | None = None,
    ) -> None:
        self.settings = settings
        self.order_engine = order_engine
        self.trade_store = trade_store
        self.open_position_store = open_position_store
        self.notifier = notifier
        self._lock = asyncio.Lock()
        self.positions: dict[str, Position] = {}
        self._cooldown_until: dict[str, datetime] = {}
        self._highest_persist_tasks: dict[str, asyncio.Task[None]] = {}

    def _cancel_highest_persist(self, symbol: str) -> None:
        task = self._highest_persist_tasks.pop(symbol, None)
        if task is not None and not task.done():
            task.cancel()

    def _schedule_highest_persist(self, symbol: str) -> None:
        self._cancel_highest_persist(symbol)

        async def _writer() -> None:
            try:
                await asyncio.sleep(_HIGHEST_PERSIST_DEBOUNCE_SECONDS)
                async with self._lock:
                    position = self.positions.get(symbol)
                    if position is None:
                        return
                    snapshot = position.model_copy(deep=True)
                await self.open_position_store.upsert(snapshot)
                logger.debug(
                    "Persisted highest_price for %s: %s",
                    symbol,
                    snapshot.highest_price,
                )
            except asyncio.CancelledError:
                raise
            finally:
                self._highest_persist_tasks.pop(symbol, None)

        self._highest_persist_tasks[symbol] = asyncio.create_task(_writer())

    async def has_open_position(self, symbol: str) -> bool:
        async with self._lock:
            return symbol in self.positions

    async def format_open_positions_message(self) -> str:
        async with self._lock:
            positions = [position.model_copy(deep=True) for position in self.positions.values()]
        return format_open_positions_message(positions)

    async def add_position(self, symbol: str, amount: Decimal, entry_price: Decimal) -> None:
        async with self._lock:
            if symbol in self.positions:
                logger.warning("Position for %s already exists. Overwriting.", symbol)

            position = Position(
                symbol=symbol,
                amount=amount,
                entry_price=entry_price,
                highest_price=entry_price,
            )
            self._cancel_highest_persist(symbol)
            self.positions[symbol] = position
            logger.info("Added position for %s: amount=%s, entry_price=%s", symbol, amount, entry_price)

        await self.open_position_store.upsert(position)

    async def recover_positions(self) -> list[Position]:
        saved = await self.open_position_store.load()
        if not saved:
            return []

        is_simulated = self.settings.bot_dry_run or not self.settings.enable_live_trading
        recovered: list[Position] = []

        for symbol, saved_position in saved.items():
            if symbol not in self.settings.symbols:
                logger.warning("Removing stale open position for %s (not in BOT_SYMBOLS)", symbol)
                await self.open_position_store.remove(symbol)
                continue

            if is_simulated:
                position = saved_position
            else:
                position = await self._reconcile_with_exchange_balance(symbol, saved_position)
                if position is None:
                    continue

            async with self._lock:
                self.positions[symbol] = position
            if position != saved_position:
                await self.open_position_store.upsert(position)
            recovered.append(position)
            logger.info(
                "Recovered position %s: amount=%s entry=%s highest=%s",
                symbol,
                position.amount,
                position.entry_price,
                position.highest_price,
            )

        if recovered and self.notifier:
            lines = [
                "♻️ <b>Open Positions Recovered</b>",
                f"{len(recovered)} position(s) resumed stop/trailing tracking:",
            ]
            for position in recovered:
                lines.append(
                    f"• {position.symbol}: {position.amount} @ {position.entry_price:.4f}"
                )
            await self.notifier.send_message("\n".join(lines))

        return recovered

    async def _reconcile_with_exchange_balance(self, symbol: str, saved_position: Position) -> Position | None:
        base_asset = symbol.split("/")[0]
        free_balance = await self.order_engine.fetch_free_balance(base_asset)
        if free_balance is None:
            logger.warning("Skipping recovery for %s: could not fetch Binance balance", symbol)
            return None

        min_qty = self.order_engine.min_position_qty(symbol)
        amount = self.order_engine.round_holding_amount(symbol, min(saved_position.amount, free_balance))
        if amount < min_qty:
            logger.warning(
                "No recoverable balance for %s (free=%s, minQty=%s); clearing stale record",
                symbol,
                free_balance,
                min_qty,
            )
            await self.open_position_store.remove(symbol)
            return None

        if amount != saved_position.amount:
            logger.info("Reconciled %s amount from file %s to exchange %s", symbol, saved_position.amount, amount)
        return saved_position.model_copy(update={"amount": amount})

    async def is_in_cooldown(self, symbol: str) -> bool:
        async with self._lock:
            until = self._cooldown_until.get(symbol)
            if until is None:
                return False
            if datetime.now(timezone.utc) >= until:
                del self._cooldown_until[symbol]
                return False
            return True

    def _compute_effective_stop(self, position: Position) -> tuple[Decimal, ExitReason]:
        initial_stop = position.entry_price * self.settings.initial_sl_pct
        arm_price = position.entry_price * (Decimal("1") + self.settings.trailing_arm_pct)
        trailing_active = position.highest_price >= arm_price
        trailing_stop = position.highest_price * (Decimal("1") - self.settings.trailing_callback_pct)

        if trailing_active:
            effective_stop = max(initial_stop, trailing_stop)
            if effective_stop == trailing_stop and trailing_stop > initial_stop:
                return effective_stop, ExitReason.TRAILING_STOP
            return effective_stop, ExitReason.STOP_LOSS
        return initial_stop, ExitReason.STOP_LOSS

    async def on_market_snapshot(self, snapshot: MarketSnapshot) -> None:
        symbol = snapshot.symbol
        book_bid = snapshot.bid
        if book_bid is None:
            return
        bid_price = book_bid.price
        if bid_price <= 0:
            return

        close_args: tuple[Position, Decimal, ExitReason, Decimal] | None = None
        async with self._lock:
            position = self.positions.get(symbol)
            if position is None:
                return

            previous_highest = position.highest_price
            position.update_highest_price(bid_price)
            if position.highest_price > previous_highest:
                self._schedule_highest_persist(symbol)

            effective_stop, exit_reason = self._compute_effective_stop(position)

            if bid_price <= effective_stop:
                self._cancel_highest_persist(symbol)
                logger.info(
                    "Exit triggered for %s at %s (entry=%s, highest=%s, stop=%s, reason=%s)",
                    symbol,
                    bid_price,
                    position.entry_price,
                    position.highest_price,
                    effective_stop,
                    exit_reason.value,
                )
                close_args = (position.model_copy(deep=True), bid_price, exit_reason, effective_stop)
                del self.positions[symbol]

        if close_args is not None:
            await self._close_position(*close_args)

    async def _restore_position(self, position: Position) -> None:
        async with self._lock:
            self.positions[position.symbol] = position
        await self.open_position_store.upsert(position)
        logger.warning("Restored open position for %s after failed exit", position.symbol)

    async def _set_cooldown(self, symbol: str) -> None:
        cooldown_seconds = self.settings.re_entry_cooldown_seconds
        if cooldown_seconds <= 0:
            return
        async with self._lock:
            self._cooldown_until[symbol] = datetime.now(timezone.utc) + timedelta(seconds=cooldown_seconds)

    async def _close_position(
        self,
        position: Position,
        trigger_price: Decimal,
        reason: ExitReason,
        effective_stop: Decimal,
    ) -> None:
        request = OrderRequest(
            symbol=position.symbol,
            side=OrderSide.SELL,
            amount=position.amount,
            price=trigger_price,
        )

        result = await self.order_engine.submit_order(request)

        if result.status == OrderStatus.REJECTED:
            logger.error("Sell order rejected for %s", position.symbol)
            await self._restore_position(position)
            if self.notifier:
                await self.notifier.send_message(
                    f"❌ <b>SELL ORDER REJECTED</b>\nSymbol: {position.symbol}\nReason: Exchange rules or insufficient balance."
                )
            return

        if result.status == OrderStatus.CANCELED:
            logger.error("Sell order canceled for %s", position.symbol)
            await self._restore_position(position)
            if self.notifier:
                await self.notifier.send_message(f"❌ <b>SELL ORDER CANCELED</b>\nSymbol: {position.symbol}")
            return

        sold_amount = position.amount
        if result.status == OrderStatus.PARTIAL and result.filled_amount > 0:
            sold_amount = self.order_engine.round_holding_amount(position.symbol, result.filled_amount)
            remaining = self.order_engine.round_holding_amount(
                position.symbol,
                position.amount - sold_amount,
            )
            min_qty = self.order_engine.min_position_qty(position.symbol)
            if remaining >= min_qty:
                await self._restore_position(position.model_copy(update={"amount": remaining}))
                if self.notifier:
                    await self.notifier.send_message(
                        f"⚠️ <b>PARTIAL SELL</b>\n{position.symbol}: sold {sold_amount}/{position.amount}, remainder still tracked."
                    )
                return

        executed_price = result.executed_price if result.executed_price is not None else trigger_price

        trade_result = build_trade_result(
            symbol=position.symbol,
            amount=sold_amount,
            entry_price=position.entry_price,
            exit_price=executed_price,
            highest_price=position.highest_price,
            exit_reason=reason,
            dry_run=result.dry_run,
            opened_at=position.created_at,
        )

        await self.trade_store.append(trade_result)
        self._cancel_highest_persist(position.symbol)
        await self.open_position_store.remove(position.symbol)
        await self._set_cooldown(position.symbol)

        logger.info(
            "Position closed for %s: pnl=%s (%s%%), reason=%s, trade_id=%s",
            position.symbol,
            trade_result.realized_pnl,
            trade_result.realized_pnl_pct,
            reason.value,
            trade_result.trade_id,
        )

        if self.notifier:
            await self.notifier.send_message(
                format_close_notification_message(
                    position=position,
                    executed_price=executed_price,
                    effective_stop=effective_stop,
                    reason=reason,
                    realized_pnl=trade_result.realized_pnl,
                    realized_pnl_pct=trade_result.realized_pnl_pct,
                    dry_run=result.dry_run,
                )
            )
