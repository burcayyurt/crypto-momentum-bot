from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, Field


class ExitReason(str, Enum):
    STOP_LOSS = "stop_loss"
    TRAILING_STOP = "trailing_stop"
    TIMEOUT = "timeout"
    MOMENTUM_FADE = "momentum_fade"
    MANUAL = "manual"
    DUST_WRITEOFF = "dust_writeoff"


class Position(BaseModel):
    symbol: str
    amount: Decimal = Field(gt=Decimal("0"))
    entry_price: Decimal = Field(gt=Decimal("0"))
    highest_price: Decimal = Field(gt=Decimal("0"))
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    
    def update_highest_price(self, current_price: Decimal) -> None:
        if current_price > self.highest_price:
            self.highest_price = current_price


class TradeResult(BaseModel):
    trade_id: str
    symbol: str
    amount: Decimal
    entry_price: Decimal
    exit_price: Decimal
    highest_price: Decimal | None = None
    realized_pnl: Decimal
    realized_pnl_pct: Decimal
    exit_reason: ExitReason
    dry_run: bool = True
    opened_at: datetime
    closed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
