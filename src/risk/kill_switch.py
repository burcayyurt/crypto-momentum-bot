from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, Field
import logging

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


class RiskEvent(BaseModel):
    event_type: RiskEventType
    reason: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ExecutionLockedError(RuntimeError):
    pass


class KillSwitch:
    def __init__(self, config: RiskConfig | None = None) -> None:
        self.config = config or RiskConfig()
        self._lock = asyncio.Lock()
        self._locked_event = asyncio.Event()
        self._events: list[RiskEvent] = []
        self._starting_balance: Decimal | None = None
        self._last_balance: Decimal | None = None
        self._consecutive_cancellations = 0

    @property
    def is_locked(self) -> bool:
        return self._locked_event.is_set()

    @property
    def events(self) -> tuple[RiskEvent, ...]:
        return tuple(self._events)

    async def assert_can_execute(self) -> None:
        if self.is_locked:
            latest = self._events[-1].reason if self._events else "Kill switch is locked"
            raise ExecutionLockedError(latest)

    async def record_api_latency(self, latency_ms: float) -> None:
        logger.debug("Binance API Latency: %.2f ms", latency_ms)
        if latency_ms > self.config.api_latency_limit_ms:
            await self.trip(
                RiskEventType.API_LATENCY,
                f"Binance API latency {latency_ms:.0f}ms exceeded {self.config.api_latency_limit_ms}ms",
            )

    async def record_balance_snapshot(self, total_balance_usdt: Decimal) -> None:
        async with self._lock:
            if self._starting_balance is None:
                self._starting_balance = total_balance_usdt
                self._last_balance = total_balance_usdt
                return
            self._last_balance = total_balance_usdt
            starting_balance = self._starting_balance

        if starting_balance <= 0:
            return

        loss_pct = ((starting_balance - total_balance_usdt) / starting_balance) * Decimal("100")
        if loss_pct >= self.config.max_balance_loss_pct:
            await self.trip(
                RiskEventType.BALANCE_DRAWDOWN,
                f"Balance drawdown {loss_pct:.2f}% exceeded {self.config.max_balance_loss_pct}%",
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
            self._locked_event.set()

    async def wait_until_locked(self) -> None:
        await self._locked_event.wait()
