from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from src.core.config import BotSettings
from src.core.sanity_check import TelegramNotifier
from src.data.binance_ws import MarketSnapshot
from src.execution.open_position_store import OpenPositionStore
from src.execution.order_engine import (
    OrderEngine,
    OrderRequest,
    OrderResult,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from src.execution.position import ExitReason, Position
from src.execution.trade_store import TradeStore, build_trade_result
from src.risk.kill_switch import ExecutionLockedError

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


def _should_momentum_fade(position: Position, settings: BotSettings, now: datetime) -> bool:
    if settings.momentum_fade_minutes <= 0:
        return False
    open_duration = now - position.created_at
    if open_duration < timedelta(minutes=settings.momentum_fade_minutes):
        return False
    if position.entry_price <= 0:
        return False
    peak_gain_pct = ((position.highest_price - position.entry_price) / position.entry_price) * Decimal("100")
    return peak_gain_pct < settings.momentum_fade_max_peak_pct


def _reporting_peak(highest: Decimal, executed_price: Decimal) -> Decimal:
    return max(highest, executed_price)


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
    reporting_peak = _reporting_peak(position.highest_price, executed_price)
    peak_gain_pct = (
        ((reporting_peak - position.entry_price) / position.entry_price) * Decimal("100")
        if position.entry_price > 0
        else Decimal("0")
    )
    left_on_table_pct = (
        ((reporting_peak - executed_price) / reporting_peak) * Decimal("100")
        if reporting_peak > 0
        else Decimal("0")
    )
    is_dry_run = "[SIMULATION] " if dry_run else ""
    pnl_icon = "🟢" if realized_pnl > 0 else "🔴" if realized_pnl < 0 else "⚪"
    reason_label = {
        ExitReason.TRAILING_STOP: "TRAILING STOP",
        ExitReason.TIMEOUT: "TIMEOUT",
        ExitReason.MOMENTUM_FADE: "MOMENTUM FADE",
    }.get(reason, reason.value.upper())
    if reason == ExitReason.TIMEOUT:
        stop_line = f"Exit trigger: position timeout ({effective_stop:.4f} bid reference)\n"
    elif reason == ExitReason.MOMENTUM_FADE:
        stop_line = f"Exit trigger: momentum fade ({effective_stop:.4f} bid reference)\n"
    else:
        stop_line = f"Stop trigger: {effective_stop:.4f} | Reason: {reason_label}\n"

    return (
        f"{pnl_icon} <b>{is_dry_run}POSITION CLOSED</b>\n"
        f"Symbol: {position.symbol}\n"
        f"Amount: {position.amount}\n"
        f"Entry: {position.entry_price:.4f} → Exit: {executed_price:.4f}\n"
        f"Peak (bid): {reporting_peak:.4f} (+{peak_gain_pct:.2f}% from entry)\n"
        f"{stop_line}"
        f"Gave back from peak: {left_on_table_pct:.2f}%\n"
        f"PnL: {realized_pnl:.4f} USDC ({realized_pnl_pct:.2f}%)"
    )


def format_open_positions_message(
    positions: list[Position],
    current_prices: dict[str, Decimal] | None = None,
) -> str:
    now = datetime.now(timezone.utc)
    if not positions:
        return "📂 <b>Open Positions</b>\nNo open positions right now."

    prices = current_prices or {}
    lines = ["📂 <b>Open Positions</b>", f"Total: {len(positions)}", ""]
    for position in sorted(positions, key=lambda item: item.symbol):
        duration = _format_open_duration(position.created_at, now)
        notional = position.amount * position.entry_price
        current_price = prices.get(position.symbol)
        current_line = (
            f"  Current (bid): {current_price:.4f}\n" if current_price is not None else "  Current (bid): —\n"
        )
        lines.append(
            f"• <b>{position.symbol}</b>\n"
            f"  Amount: {position.amount}\n"
            f"  Entry: {position.entry_price:.4f} | Peak: {position.highest_price:.4f}\n"
            f"{current_line}"
            f"  Approx. value: {notional:.2f} USDC\n"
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
        self._last_bid_prices: dict[str, Decimal] = {}
        self._break_even_announced: set[str] = set()
        self._trailing_announced: set[str] = set()

    def _discard_position(self, symbol: str) -> None:
        self._break_even_announced.discard(symbol)
        self._trailing_announced.discard(symbol)
        del self.positions[symbol]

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

    async def list_open_symbols(self) -> list[str]:
        async with self._lock:
            return list(self.positions.keys())

    async def open_position_count(self) -> int:
        async with self._lock:
            return len(self.positions)

    async def open_positions_value(self) -> Decimal:
        """Mark-to-market value of open positions using the latest seen bid.

        Falls back to entry price when no bid has been observed yet. Never uses
        the peak (highest) price, which would overstate equity and mask drawdown.
        """
        async with self._lock:
            total = Decimal("0")
            for symbol, position in self.positions.items():
                mark_price = self._last_bid_prices.get(symbol) or position.entry_price
                total += position.amount * mark_price
            return total

    async def format_open_positions_message(self) -> str:
        async with self._lock:
            positions = [position.model_copy(deep=True) for position in self.positions.values()]
            current_prices = dict(self._last_bid_prices)
        return format_open_positions_message(positions, current_prices)

    async def add_position(
        self,
        symbol: str,
        amount: Decimal,
        entry_price: Decimal,
        initial_bid: Decimal | None = None,
    ) -> None:
        async with self._lock:
            if symbol in self.positions:
                logger.warning("Position for %s already exists. Overwriting.", symbol)

            raw_peak = initial_bid or self._last_bid_prices.get(symbol) or entry_price
            # The initial peak seeds the trailing high. A bid above the entry
            # (fill) price signals a stale/corrupt snapshot and would arm the
            # trailing stop off a phantom high, tripping an instant false exit.
            # Clamp the seed to the entry price so trailing only arms on real gains.
            if raw_peak > entry_price:
                logger.warning(
                    "Ignoring implausible initial peak for %s: bid=%s > entry=%s; seeding peak at entry",
                    symbol,
                    raw_peak,
                    entry_price,
                )
                peak_bid = entry_price
            else:
                peak_bid = raw_peak
            position = Position(
                symbol=symbol,
                amount=amount,
                entry_price=entry_price,
                highest_price=peak_bid,
            )
            self._cancel_highest_persist(symbol)
            self.positions[symbol] = position
            logger.info(
                "Added position for %s: amount=%s, entry_price=%s, initial_peak_bid=%s",
                symbol,
                amount,
                entry_price,
                peak_bid,
            )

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

    async def cooldown_remaining_minutes(self, symbol: str) -> int | None:
        async with self._lock:
            until = self._cooldown_until.get(symbol)
            if until is None:
                return None
            remaining_seconds = (until - datetime.now(timezone.utc)).total_seconds()
            if remaining_seconds <= 0:
                return None
            return max(1, int(remaining_seconds // 60) + (1 if remaining_seconds % 60 else 0))

    async def cooldown_remaining_seconds(self, symbol: str) -> int | None:
        async with self._lock:
            until = self._cooldown_until.get(symbol)
            if until is None:
                return None
            remaining_seconds = (until - datetime.now(timezone.utc)).total_seconds()
            if remaining_seconds <= 0:
                return None
            return int(remaining_seconds)

    def _cost_basis_entry(self, position: Position) -> Decimal:
        fee_ratio = self.settings.taker_fee_bps / Decimal("10000")
        return position.entry_price * (Decimal("1") + fee_ratio)

    def _initial_stop_price(self, position: Position) -> Decimal:
        return self._cost_basis_entry(position) * self.settings.initial_sl_pct

    @staticmethod
    def _unrealized_pnl_pct(entry_price: Decimal, bid_price: Decimal) -> Decimal:
        if entry_price <= 0:
            return Decimal("0")
        return ((bid_price - entry_price) / entry_price) * Decimal("100")

    def _break_even_stop_price(self, position: Position) -> Decimal | None:
        if self.settings.break_even_trigger_pct <= 0:
            return None
        trigger_price = position.entry_price * (
            Decimal("1") + self.settings.break_even_trigger_pct / Decimal("100")
        )
        if position.highest_price < trigger_price:
            return None
        # Fee-neutral exit price for a spot round-trip:
        #   entry * (1 + buy_fee) / (1 - sell_fee)
        # Selling exactly at entry*1.001 loses money because round-trip taker
        # fees (~2x per-side) exceed that gain. break_even_profit_pct is now the
        # net margin we want to lock in *on top of* covering fees.
        fee = self.settings.taker_fee_bps / Decimal("10000")
        breakeven_price = position.entry_price * (Decimal("1") + fee) / (Decimal("1") - fee)
        margin = self.settings.break_even_profit_pct / Decimal("100")
        return breakeven_price * (Decimal("1") + margin)

    def _floor_stop_price(self, position: Position) -> Decimal:
        initial_stop = self._initial_stop_price(position)
        break_even_stop = self._break_even_stop_price(position)
        if break_even_stop is not None:
            return max(initial_stop, break_even_stop)
        return initial_stop

    def _maybe_announce_trailing_arm(self, symbol: str, position: Position) -> None:
        arm_price = position.entry_price * (Decimal("1") + self.settings.trailing_arm_pct)
        if position.highest_price < arm_price:
            return
        if symbol in self._trailing_announced:
            return
        self._trailing_announced.add(symbol)
        arm_pct_display = self.settings.trailing_arm_pct * Decimal("100")
        callback_pct_display = self.settings.trailing_callback_pct * Decimal("100")
        logger.info(
            "Trailing stop armed for %s at peak %s (+%.3f%% from entry, %.3f%% callback from peak).",
            symbol,
            position.highest_price,
            arm_pct_display,
            callback_pct_display,
        )

    def _maybe_announce_break_even(self, symbol: str, position: Position) -> None:
        break_even_stop = self._break_even_stop_price(position)
        if break_even_stop is None:
            return
        current_stop = self._initial_stop_price(position)
        if break_even_stop <= current_stop:
            return
        if symbol in self._break_even_announced:
            return
        self._break_even_announced.add(symbol)
        logger.info(
            "Break-even activated for %s. Stop-loss moved up to %.4f (+%s%%) to secure capital and cover fees.",
            symbol,
            break_even_stop,
            self.settings.break_even_profit_pct,
        )

    def _compute_effective_stop(self, position: Position) -> tuple[Decimal, ExitReason]:
        floor_stop = self._floor_stop_price(position)
        arm_price = position.entry_price * (Decimal("1") + self.settings.trailing_arm_pct)
        trailing_active = position.highest_price >= arm_price
        trailing_stop = position.highest_price * (Decimal("1") - self.settings.trailing_callback_pct)

        if trailing_active:
            effective_stop = max(floor_stop, trailing_stop)
            if effective_stop == trailing_stop and trailing_stop > floor_stop:
                return effective_stop, ExitReason.TRAILING_STOP
            return effective_stop, ExitReason.STOP_LOSS
        return floor_stop, ExitReason.STOP_LOSS

    def _track_peak_bid(self, symbol: str, bid_price: Decimal, position: Position) -> None:
        previous_highest = position.highest_price
        position.update_highest_price(bid_price)
        if position.highest_price > previous_highest:
            self._schedule_highest_persist(symbol)

    async def on_market_snapshot(self, snapshot: MarketSnapshot) -> None:
        symbol = snapshot.symbol
        book_bid = snapshot.bid
        if book_bid is None:
            return
        bid_price = book_bid.price
        if bid_price <= 0:
            return

        close_args: tuple[Position, Decimal, ExitReason, Decimal, OrderType] | None = None
        now = datetime.now(timezone.utc)
        async with self._lock:
            self._last_bid_prices[symbol] = bid_price
            position = self.positions.get(symbol)
            if position is None:
                return

            self._track_peak_bid(symbol, bid_price, position)

            self._maybe_announce_break_even(symbol, position)
            self._maybe_announce_trailing_arm(symbol, position)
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
                close_args = (
                    position.model_copy(deep=True),
                    bid_price,
                    exit_reason,
                    effective_stop,
                    OrderType.MARKET,
                )
                self._discard_position(symbol)

            if close_args is None and _should_momentum_fade(position, self.settings, now):
                self._cancel_highest_persist(symbol)
                open_mins = int((now - position.created_at).total_seconds() // 60)
                peak_gain_pct = (
                    ((position.highest_price - position.entry_price) / position.entry_price) * Decimal("100")
                    if position.entry_price > 0
                    else Decimal("0")
                )
                logger.info(
                    "Position %s closed due to momentum fade (open %sm, peak gain %.2f%% < %.2f%%). Freeing up capital.",
                    symbol,
                    open_mins,
                    peak_gain_pct,
                    self.settings.momentum_fade_max_peak_pct,
                )
                close_args = (
                    position.model_copy(deep=True),
                    bid_price,
                    ExitReason.MOMENTUM_FADE,
                    bid_price,
                    OrderType.MARKET,
                )
                self._discard_position(symbol)

            timeout_minutes = self.settings.position_timeout_minutes
            if close_args is None and timeout_minutes > 0:
                open_duration = now - position.created_at
                if open_duration >= timedelta(minutes=timeout_minutes):
                    self._cancel_highest_persist(symbol)
                    open_mins = int(open_duration.total_seconds() // 60)
                    unrealized_pct = self._unrealized_pnl_pct(position.entry_price, bid_price)
                    logger.info(
                        "Position %s closed due to timeout (open for > %s mins, actual=%s mins; "
                        "entry=%s bid=%s highest=%s stop=%s unrealized=%.2f%%). Freeing up capital.",
                        symbol,
                        timeout_minutes,
                        open_mins,
                        position.entry_price,
                        bid_price,
                        position.highest_price,
                        effective_stop,
                        unrealized_pct,
                    )
                    close_args = (
                        position.model_copy(deep=True),
                        bid_price,
                        ExitReason.TIMEOUT,
                        bid_price,
                        OrderType.MARKET,
                    )
                    self._discard_position(symbol)

        if close_args is not None:
            await self._close_position(*close_args)

    async def _restore_position(self, position: Position) -> None:
        async with self._lock:
            self.positions[position.symbol] = position
        await self.open_position_store.upsert(position)
        logger.warning("Restored open position for %s after failed exit", position.symbol)

    def _cooldown_for_exit(self, reason: ExitReason) -> timedelta | None:
        if reason == ExitReason.TRAILING_STOP:
            seconds = self.settings.re_entry_cooldown_seconds
            if seconds <= 0:
                return None
            return timedelta(seconds=seconds)
        minutes = self.settings.symbol_cooldown_minutes
        if minutes <= 0:
            return None
        return timedelta(minutes=minutes)

    async def _set_cooldown(self, symbol: str, reason: ExitReason) -> None:
        duration = self._cooldown_for_exit(reason)
        if duration is None:
            return
        async with self._lock:
            self._cooldown_until[symbol] = datetime.now(timezone.utc) + duration
        if reason == ExitReason.TRAILING_STOP:
            logger.info(
                "Cooldown for %s: %ss after %s (successful exit)",
                symbol,
                int(duration.total_seconds()),
                reason.value,
            )
        else:
            logger.info(
                "Cooldown for %s: %sm after %s (prevent fee bleed)",
                symbol,
                int(duration.total_seconds() // 60),
                reason.value,
            )

    async def _submit_exit_sell(
        self,
        symbol: str,
        sell_amount: Decimal,
        trigger_price: Decimal,
    ) -> OrderResult:
        fresh_bid = await self.order_engine.fetch_best_bid_price(symbol)
        limit_price = fresh_bid if fresh_bid is not None and fresh_bid > 0 else trigger_price
        ioc_request = OrderRequest(
            symbol=symbol,
            side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.IOC,
            amount=sell_amount,
            price=limit_price,
        )
        result = await self.order_engine.submit_order(ioc_request)
        if result.filled_amount > 0:
            return result

        logger.warning(
            "IOC exit unfilled for %s at %s (status=%s); falling back to MARKET",
            symbol,
            limit_price,
            result.status.value,
        )
        market_request = OrderRequest(
            symbol=symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            amount=sell_amount,
        )
        return await self.order_engine.submit_order(market_request)

    async def _close_position(
        self,
        position: Position,
        trigger_price: Decimal,
        reason: ExitReason,
        effective_stop: Decimal,
        order_type: OrderType = OrderType.MARKET,
    ) -> None:
        sell_amount = await self.order_engine.resolve_exit_sell_amount(position.symbol, position.amount)
        if sell_amount is None:
            logger.error("Could not resolve sell amount for %s exit", position.symbol)
            await self._restore_position(position)
            if self.notifier:
                await self.notifier.send_message(
                    f"❌ <b>EXIT FAILED</b>\nSymbol: {position.symbol}\n"
                    f"Could not resolve sell amount (insufficient balance or exchange rules)."
                )
            return

        # Binance's MARKET order path has no local minNotional pre-check (it can
        # only be validated against a price, and MARKET orders carry none), so a
        # dust-sized remainder would otherwise reach the exchange, get rejected
        # (-1013 NOTIONAL) as a raised exception, and silently vanish from
        # tracking (discarded from memory before this call, never restored).
        # Detect it up front using the trigger price as a fresh estimate and
        # write it off explicitly instead of ever attempting the doomed order.
        min_notional = self.order_engine.min_order_notional(position.symbol)
        estimated_notional = sell_amount * trigger_price
        if min_notional > 0 and estimated_notional < min_notional:
            await self.open_position_store.remove(position.symbol)
            logger.warning(
                "Unsellable dust for %s: %s units (~%.4f USDC) below exchange minNotional %s. "
                "Dropping from tracking; funds remain in wallet and require manual handling.",
                position.symbol,
                sell_amount,
                estimated_notional,
                min_notional,
            )
            if self.notifier:
                await self.notifier.send_message(
                    f"⚠️ <b>DUST POSITION WRITTEN OFF</b>\nSymbol: {position.symbol}\n"
                    f"Amount: {sell_amount} (~{estimated_notional:.4f} USDC)\n"
                    f"Below exchange minimum order size ({min_notional} USDC) and cannot be sold automatically.\n"
                    f"The bot has stopped tracking it. The asset remains in your wallet — "
                    f"use Binance's 'Convert Small Balances to BNB' feature or manually trade "
                    f"it off to recover the value."
                )
            return

        try:
            result = await self._submit_exit_sell(position.symbol, sell_amount, trigger_price)
        except ExecutionLockedError as exc:
            logger.error(
                "Exit sell unexpectedly blocked for %s while kill switch locked: %s",
                position.symbol,
                exc,
            )
            await self._restore_position(position)
            if self.notifier:
                await self.notifier.send_message(
                    f"❌ <b>EXIT BLOCKED</b>\nSymbol: {position.symbol}\nKill switch blocked sell unexpectedly."
                )
            return
        except Exception as exc:
            # Safety net: any other unexpected exchange/network error (e.g. a
            # rejected order that raises instead of returning a REJECTED
            # status) must never let a position silently disappear from
            # tracking. Restore it so the next tick retries the exit.
            logger.error(
                "Unexpected error submitting exit sell for %s: %s",
                position.symbol,
                exc,
                exc_info=True,
            )
            await self._restore_position(position)
            if self.notifier:
                await self.notifier.send_message(
                    f"❌ <b>EXIT ERROR</b>\nSymbol: {position.symbol}\n"
                    f"Unexpected error: {type(exc).__name__}: {exc}\nWill retry on next tick."
                )
            return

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

        sold_amount = sell_amount
        if result.status == OrderStatus.PARTIAL and result.filled_amount > 0:
            sold_amount = self.order_engine.round_holding_amount(position.symbol, result.filled_amount)
            remaining = self.order_engine.round_holding_amount(
                position.symbol,
                sell_amount - sold_amount,
            )
            min_qty = self.order_engine.min_position_qty(position.symbol)
            if remaining >= min_qty:
                await self._restore_position(position.model_copy(update={"amount": remaining}))
                if self.notifier:
                    await self.notifier.send_message(
                        f"⚠️ <b>PARTIAL SELL</b>\n{position.symbol}: sold {sold_amount}/{sell_amount}, remainder still tracked."
                    )
                return

        executed_price = result.executed_price if result.executed_price is not None else trigger_price
        reporting_peak = _reporting_peak(position.highest_price, executed_price)

        trade_result = build_trade_result(
            symbol=position.symbol,
            amount=sold_amount,
            entry_price=position.entry_price,
            exit_price=executed_price,
            highest_price=reporting_peak,
            exit_reason=reason,
            dry_run=result.dry_run,
            opened_at=position.created_at,
            taker_fee_bps=self.settings.taker_fee_bps,
        )

        await self.trade_store.append(trade_result)
        self._cancel_highest_persist(position.symbol)
        await self.open_position_store.remove(position.symbol)
        await self._set_cooldown(position.symbol, reason)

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
