from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)


class RiskEventType(str, Enum):
    API_LATENCY = "api_latency"
    BALANCE_DRAWDOWN = "balance_drawdown"
    CONSECUTIVE_CANCELS = "consecutive_cancels"
    TELEGRAM_COMMAND = "telegram_command"
    MANUAL = "manual"


class RiskConfig(BaseModel):
    api_latency_limit_ms: int = Field(default=1500, gt=0)
    max_balance_loss_pct: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    max_consecutive_cancellations: int = Field(default=3, gt=0)
    drawdown_confirm_seconds: int = Field(
        default=3,
        ge=0,
        description="Wait and re-check equity before tripping on drawdown (0 = immediate trip)",
    )


class RiskEvent(BaseModel):
    event_type: RiskEventType
    reason: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ExecutionLockedError(RuntimeError):
    pass


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


# Locks triggered by a human stay locked until a human unlocks them. They must
# survive the UTC-midnight daily reset so the bot never silently resumes live
# trading after an operator pulled the kill switch.
_STICKY_LOCK_EVENTS = frozenset({RiskEventType.TELEGRAM_COMMAND, RiskEventType.MANUAL})


class KillSwitch:
    def __init__(self, config: RiskConfig | None = None) -> None:
        self.config = config or RiskConfig()
        self._lock = asyncio.Lock()
        self._drawdown_confirm_lock = asyncio.Lock()
        self._locked_event = asyncio.Event()
        self._events: list[RiskEvent] = []
        self._daily_utc_date: date | None = None
        self._daily_start_balance: Decimal | None = None
        self._daily_high_water_mark: Decimal | None = None
        self._last_balance: Decimal | None = None
        self._consecutive_cancellations = 0
        self._requires_manual_unlock = False

    @property
    def is_locked(self) -> bool:
        return self._locked_event.is_set()

    @property
    def events(self) -> tuple[RiskEvent, ...]:
        return tuple(self._events)

    async def assert_can_enter(self) -> None:
        if self.is_locked:
            latest = self._events[-1].reason if self._events else "Kill switch is locked"
            raise ExecutionLockedError(latest)

    async def assert_can_execute(self) -> None:
        """Block new entries when the kill switch is locked."""
        await self.assert_can_enter()

    async def record_api_latency(self, latency_ms: float, *, trip_on_exceed: bool = True) -> None:
        logger.debug("Binance API latency: %.2f ms", latency_ms)
        if latency_ms <= self.config.api_latency_limit_ms:
            return
        if trip_on_exceed:
            await self.trip(
                RiskEventType.API_LATENCY,
                f"Binance API latency {latency_ms:.0f}ms exceeded {self.config.api_latency_limit_ms}ms",
            )
        else:
            logger.warning(
                "Binance API latency %.0fms exceeded %dms (monitoring only, kill switch not tripped)",
                latency_ms,
                self.config.api_latency_limit_ms,
            )

    async def _reset_daily_state(
        self,
        total_balance_usdc: Decimal,
        *,
        auto_unlock: bool,
        reason: str,
    ) -> bool:
        async with self._lock:
            was_locked = self._locked_event.is_set()
            sticky_lock = self._requires_manual_unlock
            today = _utc_today()
            self._daily_utc_date = today
            self._daily_start_balance = total_balance_usdc
            self._daily_high_water_mark = total_balance_usdc
            self._last_balance = total_balance_usdc
            self._consecutive_cancellations = 0

            did_auto_unlock = auto_unlock and was_locked and not sticky_lock
            if did_auto_unlock:
                self._locked_event.clear()
                self._events.clear()

        if did_auto_unlock:
            logger.warning(
                "%s Kill switch unlocked for new UTC day %s (reference balance=%s)",
                reason,
                today.isoformat(),
                total_balance_usdc,
            )
        elif auto_unlock and was_locked and sticky_lock:
            logger.warning(
                "%s Daily reset kept kill switch LOCKED (manual/Telegram lock requires explicit /unlock)",
                reason,
            )
        else:
            logger.info(
                "%s Daily drawdown reference set for UTC %s: start=%s high_water=%s",
                reason,
                today.isoformat(),
                total_balance_usdc,
                total_balance_usdc,
            )
        return was_locked

    @staticmethod
    def _drawdown_pct(reference_balance: Decimal, equity: Decimal) -> Decimal:
        if reference_balance <= 0:
            return Decimal("0")
        return ((reference_balance - equity) / reference_balance) * Decimal("100")

    async def _confirm_drawdown_trip(
        self,
        *,
        initial_loss_pct: Decimal,
        reference_balance: Decimal,
        daily_start_balance: Decimal,
        recheck_equity: Callable[[], Awaitable[Decimal | None]],
    ) -> None:
        confirm_seconds = self.config.drawdown_confirm_seconds
        async with self._drawdown_confirm_lock:
            if self.is_locked:
                return

            logger.warning(
                "Drawdown threshold exceeded (%.2f%%), confirming in %ss before kill switch...",
                initial_loss_pct,
                confirm_seconds,
            )
            await asyncio.sleep(confirm_seconds)

            if self.is_locked:
                return

            confirmed_equity = await recheck_equity()
            if confirmed_equity is None:
                logger.warning(
                    "Drawdown confirm skipped: could not re-fetch equity after %ss",
                    confirm_seconds,
                )
                return

            confirmed_loss_pct = self._drawdown_pct(reference_balance, confirmed_equity)
            if confirmed_loss_pct >= self.config.max_balance_loss_pct:
                await self.trip(
                    RiskEventType.BALANCE_DRAWDOWN,
                    (
                        f"Daily balance drawdown {confirmed_loss_pct:.2f}% exceeded "
                        f"{self.config.max_balance_loss_pct}% "
                        f"(day start={daily_start_balance}, day high={reference_balance})"
                    ),
                )
                return

            logger.info(
                "Drawdown false alarm dismissed after %ss confirm (equity recovered: %s)",
                confirm_seconds,
                confirmed_equity,
            )

    async def record_balance_snapshot(
        self,
        total_balance_usdc: Decimal,
        *,
        recheck_equity: Callable[[], Awaitable[Decimal | None]] | None = None,
    ) -> None:
        today = _utc_today()
        async with self._lock:
            day_changed = self._daily_utc_date != today

        if day_changed:
            await self._reset_daily_state(
                total_balance_usdc,
                auto_unlock=True,
                reason="UTC midnight daily reset:",
            )
            return

        async with self._lock:
            if self._daily_start_balance is None or self._daily_high_water_mark is None:
                self._daily_utc_date = today
                self._daily_start_balance = total_balance_usdc
                self._daily_high_water_mark = total_balance_usdc
                self._last_balance = total_balance_usdc
                return

            self._last_balance = total_balance_usdc
            if total_balance_usdc > self._daily_high_water_mark:
                self._daily_high_water_mark = total_balance_usdc
            reference_balance = self._daily_high_water_mark
            daily_start_balance = self._daily_start_balance

        loss_pct = self._drawdown_pct(reference_balance, total_balance_usdc)
        if loss_pct < self.config.max_balance_loss_pct:
            return

        if (
            self.config.drawdown_confirm_seconds <= 0
            or recheck_equity is None
        ):
            await self.trip(
                RiskEventType.BALANCE_DRAWDOWN,
                (
                    f"Daily balance drawdown {loss_pct:.2f}% exceeded "
                    f"{self.config.max_balance_loss_pct}% "
                    f"(day start={daily_start_balance}, day high={reference_balance})"
                ),
            )
            return

        await self._confirm_drawdown_trip(
            initial_loss_pct=loss_pct,
            reference_balance=reference_balance,
            daily_start_balance=daily_start_balance,
            recheck_equity=recheck_equity,
        )

    async def record_order_cancelled(self) -> None:
        async with self._lock:
            self._consecutive_cancellations += 1
            cancellations = self._consecutive_cancellations

        if cancellations >= self.config.max_consecutive_cancellations:
            await self.trip(
                RiskEventType.CONSECUTIVE_CANCELS,
                f"{cancellations} consecutive order cancellations detected",
            )

    async def record_order_accepted(self) -> None:
        async with self._lock:
            self._consecutive_cancellations = 0

    async def trip(self, event_type: RiskEventType, reason: str) -> None:
        async with self._lock:
            if self._locked_event.is_set():
                return
            logger.critical("KILL SWITCH TRIPPED! Type: %s, Reason: %s", event_type.value, reason)
            self._events.append(RiskEvent(event_type=event_type, reason=reason))
            self._requires_manual_unlock = event_type in _STICKY_LOCK_EVENTS
            self._locked_event.set()

    async def unlock(self, reason: str, *, current_equity: Decimal | None = None) -> bool:
        async with self._lock:
            was_locked = self._locked_event.is_set()
            previous_hwm = self._daily_high_water_mark
            self._locked_event.clear()
            self._consecutive_cancellations = 0
            self._requires_manual_unlock = False
            self._events.clear()

            if current_equity is not None:
                if self._daily_utc_date is None:
                    self._daily_utc_date = _utc_today()
                if self._daily_start_balance is None:
                    self._daily_start_balance = current_equity
                self._daily_high_water_mark = current_equity
                self._last_balance = current_equity

        if was_locked:
            if current_equity is not None:
                logger.warning(
                    "Kill switch unlocked: %s (daily high water mark reset to %s, was %s)",
                    reason,
                    current_equity,
                    previous_hwm,
                )
            else:
                logger.warning("Kill switch unlocked: %s", reason)
        else:
            logger.info("Kill switch unlock requested but switch was already open")
        return was_locked

    async def wait_until_locked(self) -> None:
        await self._locked_event.wait()
