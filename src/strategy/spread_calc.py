from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, Field

from src.data.binance_ws import MarketSnapshot, OrderBookLevel
import logging

logger = logging.getLogger(__name__)


class SpreadSignalType(str, Enum):
    BUY = "AL"
    HOLD = "BEKLE"


class VolumeSample(BaseModel):
    timestamp: datetime
    volume_usdt: Decimal = Field(ge=Decimal("0"))


class SpreadSignal(BaseModel):
    symbol: str
    signal_type: SpreadSignalType
    snapshot: MarketSnapshot
    limit_price: Decimal = Field(gt=Decimal("0"), description="Best ask at signal time for LIMIT IOC entry")
    recent_volume_usdt: Decimal = Field(ge=Decimal("0"))
    baseline_volume_usdt: Decimal = Field(ge=Decimal("0"))
    spread_bps: Decimal = Field(ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(ge=Decimal("0"))
    reason: str
    created_at: datetime


class SpreadCalculatorConfig(BaseModel):
    volume_window_seconds: int = Field(default=60, gt=0)
    baseline_window_seconds: int = Field(default=300, gt=60)
    volume_spike_multiplier: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    min_recent_volume_usdt: Decimal = Field(default=Decimal("500.0"), ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(default=Decimal("5.0"), ge=Decimal("0"))
    min_baseline_volume: Decimal = Field(default=Decimal("0.00000001"), gt=Decimal("0"))
    min_order_usdt_amount: Decimal = Field(
        default=Decimal("25.0"),
        gt=Decimal("0"),
        description="Minimum USDT notional at best bid/ask to allow a signal",
    )


class SpreadCalculator:
    def __init__(self, config: SpreadCalculatorConfig | None = None) -> None:
        self.config = config or SpreadCalculatorConfig()
        self._samples: dict[str, deque[VolumeSample]] = defaultdict(deque)

    def on_market_snapshot(self, snapshot: MarketSnapshot) -> SpreadSignal | None:
        if snapshot.trade_quantity > 0:
            self._append_volume(snapshot)

        if snapshot.bid is None or snapshot.ask is None or snapshot.spread_bps is None:
            return None

        recent_volume_usdt = self._volume_since(snapshot.symbol, snapshot.event_time, self.config.volume_window_seconds)
        baseline_volume_usdt = self._baseline_volume(snapshot.symbol, snapshot.event_time)
        spread_bps = snapshot.spread_bps

        has_volume_spike = (
            recent_volume_usdt >= self.config.min_recent_volume_usdt
            and recent_volume_usdt >= baseline_volume_usdt * self.config.volume_spike_multiplier
        )
        is_spread_tight = spread_bps <= self.config.max_allowed_spread_bps
        bid_liquidity_usdt, ask_liquidity_usdt = self._top_of_book_liquidity_usdt(snapshot)
        has_sufficient_book_depth = (
            bid_liquidity_usdt >= self.config.min_order_usdt_amount
            and ask_liquidity_usdt >= self.config.min_order_usdt_amount
        )

        logger.debug(
            "Calc [%s]: recent_vol_usdt=%.4f (spike=%s), spread_bps=%s (max=%s, tight=%s), "
            "bid_usdt=%.4f ask_usdt=%.4f (min=%s, depth_ok=%s)",
            snapshot.symbol,
            recent_volume_usdt,
            has_volume_spike,
            spread_bps,
            self.config.max_allowed_spread_bps,
            is_spread_tight,
            bid_liquidity_usdt,
            ask_liquidity_usdt,
            self.config.min_order_usdt_amount,
            has_sufficient_book_depth,
        )

        if has_volume_spike and is_spread_tight and has_sufficient_book_depth:
            return SpreadSignal(
                symbol=snapshot.symbol,
                signal_type=SpreadSignalType.BUY,
                snapshot=snapshot,
                limit_price=snapshot.ask.price,
                recent_volume_usdt=recent_volume_usdt,
                baseline_volume_usdt=baseline_volume_usdt,
                spread_bps=spread_bps,
                max_allowed_spread_bps=self.config.max_allowed_spread_bps,
                reason="Recent volume spiked and spread is tight enough for momentum entry",
                created_at=snapshot.received_at,
            )
        return None

    @staticmethod
    def _level_liquidity_usdt(level: OrderBookLevel) -> Decimal:
        return level.price * level.quantity

    def _top_of_book_liquidity_usdt(self, snapshot: MarketSnapshot) -> tuple[Decimal, Decimal]:
        assert snapshot.bid is not None and snapshot.ask is not None
        return (
            self._level_liquidity_usdt(snapshot.bid),
            self._level_liquidity_usdt(snapshot.ask),
        )

    def _append_volume(self, snapshot: MarketSnapshot) -> None:
        samples = self._samples[snapshot.symbol]
        volume_usdt = snapshot.trade_quantity * (snapshot.trade_price or Decimal("0"))
        samples.append(VolumeSample(timestamp=snapshot.event_time, volume_usdt=volume_usdt))
        cutoff = snapshot.event_time - timedelta(seconds=self.config.baseline_window_seconds)
        while samples and samples[0].timestamp < cutoff:
            samples.popleft()

    def _volume_since(self, symbol: str, now: datetime, seconds: int) -> Decimal:
        cutoff = now - timedelta(seconds=seconds)
        return sum((sample.volume_usdt for sample in self._samples[symbol] if sample.timestamp >= cutoff), Decimal("0"))

    def _baseline_volume(self, symbol: str, now: datetime) -> Decimal:
        recent_cutoff = now - timedelta(seconds=self.config.volume_window_seconds)
        baseline_cutoff = now - timedelta(seconds=self.config.baseline_window_seconds)
        baseline_samples = [
            sample
            for sample in self._samples[symbol]
            if baseline_cutoff <= sample.timestamp < recent_cutoff
        ]
        if not baseline_samples:
            return self.config.min_baseline_volume
        baseline_total = sum((sample.volume_usdt for sample in baseline_samples), Decimal("0"))
        baseline_seconds = self.config.baseline_window_seconds - self.config.volume_window_seconds
        windows = Decimal(baseline_seconds) / Decimal(self.config.volume_window_seconds)
        return max(baseline_total / windows, self.config.min_baseline_volume)
