from __future__ import annotations

import logging
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, Field

from src.data.binance_ws import MarketSnapshot, OrderBookLevel

logger = logging.getLogger(__name__)


class SpreadSignalType(str, Enum):
    BUY = "BUY"
    HOLD = "HOLD"


class TradeSample(BaseModel):
    timestamp: datetime
    price: Decimal = Field(gt=Decimal("0"))
    volume_usdc: Decimal = Field(ge=Decimal("0"))


@dataclass(frozen=True)
class _SignalCandleMetrics:
    retr_pct: Decimal
    body_ratio: Decimal
    is_bullish: bool


class SpreadSignal(BaseModel):
    symbol: str
    signal_type: SpreadSignalType
    snapshot: MarketSnapshot
    limit_price: Decimal = Field(gt=Decimal("0"), description="Best ask at signal time for LIMIT IOC entry")
    recent_volume_usdc: Decimal = Field(ge=Decimal("0"))
    baseline_volume_usdc: Decimal = Field(ge=Decimal("0"))
    spread_bps: Decimal = Field(ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(ge=Decimal("0"))
    reason: str
    created_at: datetime


class SpreadCalculatorConfig(BaseModel):
    volume_window_seconds: int = Field(default=60, gt=0)
    baseline_window_seconds: int = Field(default=300, gt=60)
    volume_spike_multiplier: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    min_recent_volume_usdc: Decimal = Field(default=Decimal("500.0"), ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(default=Decimal("5.0"), ge=Decimal("0"))
    min_baseline_volume: Decimal = Field(default=Decimal("0.00000001"), gt=Decimal("0"))
    min_order_usdc_amount: Decimal = Field(
        default=Decimal("25.0"),
        gt=Decimal("0"),
        description="Minimum USDC notional at best bid/ask to allow a signal",
    )
    min_signal_candle_retr_pct: Decimal = Field(default=Decimal("0.8"), ge=Decimal("0"))
    min_candle_body_ratio: Decimal = Field(default=Decimal("0.60"), ge=Decimal("0"), le=Decimal("1"))
    entry_confirmation_seconds: int = Field(
        default=5,
        ge=0,
        description=(
            "Momentum+spike conditions must hold continuously for this long before a BUY "
            "fires, so the entry isn't placed at the exact top tick of a spike that is "
            "already exhausted (0 = fire immediately, old behavior)"
        ),
    )


class SpreadCalculator:
    def __init__(self, config: SpreadCalculatorConfig | None = None) -> None:
        self.config = config or SpreadCalculatorConfig()
        self._samples: dict[str, deque[TradeSample]] = defaultdict(deque)
        # Edge-triggered gate: emit at most one BUY per volume-spike event.
        # Latched while the spike condition holds; released when volume normalizes.
        self._spike_latched: dict[str, bool] = defaultdict(bool)
        # Timestamp when momentum+spike conditions first became true for the
        # current spike event; None while unconfirmed. Used to require the
        # setup to survive a short confirmation window before entering, since
        # firing on the very first qualifying tick tends to buy the exact top
        # of a spike that is already exhausted (see stop_loss post-mortem:
        # many entries never traded above entry price even once).
        self._momentum_confirmed_since: dict[str, datetime | None] = defaultdict(lambda: None)

    def on_market_snapshot(self, snapshot: MarketSnapshot) -> SpreadSignal | None:
        if snapshot.trade_quantity > 0 and snapshot.trade_price is not None:
            self._append_trade(snapshot)

        if snapshot.bid is None or snapshot.ask is None or snapshot.spread_bps is None:
            return None

        if not self._is_volume_buffer_warmed(snapshot.symbol, snapshot.event_time):
            logger.debug(
                "Calc [%s]: volume buffer warming up (need %ds of trade history)",
                snapshot.symbol,
                self.config.volume_window_seconds,
            )
            return None

        recent_volume_usdc = self._volume_since(snapshot.symbol, snapshot.event_time, self.config.volume_window_seconds)
        baseline_volume_usdc = self._baseline_volume(snapshot.symbol, snapshot.event_time)
        spread_bps = snapshot.spread_bps

        has_volume_spike = (
            recent_volume_usdc >= self.config.min_recent_volume_usdc
            and recent_volume_usdc >= baseline_volume_usdc * self.config.volume_spike_multiplier
        )
        is_spread_tight = spread_bps <= self.config.max_allowed_spread_bps
        bid_liquidity_usdc, ask_liquidity_usdc = self._top_of_book_liquidity_usdc(snapshot)
        has_sufficient_book_depth = (
            bid_liquidity_usdc >= self.config.min_order_usdc_amount
            and ask_liquidity_usdc >= self.config.min_order_usdc_amount
        )

        logger.debug(
            "Calc [%s]: recent_vol_usdc=%.4f (spike=%s), spread_bps=%s (max=%s, tight=%s), "
            "bid_usdc=%.4f ask_usdc=%.4f (min=%s, depth_ok=%s)",
            snapshot.symbol,
            recent_volume_usdc,
            has_volume_spike,
            spread_bps,
            self.config.max_allowed_spread_bps,
            is_spread_tight,
            bid_liquidity_usdc,
            ask_liquidity_usdc,
            self.config.min_order_usdc_amount,
            has_sufficient_book_depth,
        )

        spike_gate = has_volume_spike and is_spread_tight and has_sufficient_book_depth
        if not spike_gate:
            # Volume/spread/depth back to normal: release latch so the next
            # genuine spike can fire a fresh BUY signal.
            self._spike_latched[snapshot.symbol] = False
            self._momentum_confirmed_since[snapshot.symbol] = None
            return None

        candle_metrics = self._signal_candle_metrics(snapshot.symbol, snapshot.event_time)
        if candle_metrics is None:
            logger.debug(
                "Skipping BUY for %s. Volume spiked but price change (0.00%%) or candle body (0.00) "
                "failed momentum check.",
                snapshot.symbol,
            )
            self._momentum_confirmed_since[snapshot.symbol] = None
            return None

        passes_momentum = (
            candle_metrics.is_bullish
            and candle_metrics.retr_pct >= self.config.min_signal_candle_retr_pct
            and candle_metrics.body_ratio >= self.config.min_candle_body_ratio
        )
        if not passes_momentum:
            logger.debug(
                "Skipping BUY for %s. Volume spiked but price change (%.2f%%) or candle body (%.2f) "
                "failed momentum check.",
                snapshot.symbol,
                candle_metrics.retr_pct,
                candle_metrics.body_ratio,
            )
            self._momentum_confirmed_since[snapshot.symbol] = None
            return None

        if self._spike_latched[snapshot.symbol]:
            # Already emitted once for this spike event; stay silent until the
            # spike condition clears. Prevents per-tick BUY spam and cooldown log floods.
            return None

        # Require the setup to survive a short confirmation window instead of
        # firing on the first qualifying tick. The candle metrics use a
        # trailing window ending "now", so the very first pass is often the
        # exact local top; re-checking a few seconds later on the
        # (now-shifted) window naturally fails passes_momentum if the move
        # has already reversed, and only fires if it's genuinely continuing.
        confirmed_since = self._momentum_confirmed_since[snapshot.symbol]
        if confirmed_since is None:
            self._momentum_confirmed_since[snapshot.symbol] = snapshot.event_time
            logger.debug(
                "Calc [%s]: momentum conditions met, awaiting %ds confirmation before entry",
                snapshot.symbol,
                self.config.entry_confirmation_seconds,
            )
            return None

        held_for_seconds = (snapshot.event_time - confirmed_since).total_seconds()
        if held_for_seconds < self.config.entry_confirmation_seconds:
            return None

        self._spike_latched[snapshot.symbol] = True

        return SpreadSignal(
            symbol=snapshot.symbol,
            signal_type=SpreadSignalType.BUY,
            snapshot=snapshot,
            limit_price=snapshot.ask.price,
            recent_volume_usdc=recent_volume_usdc,
            baseline_volume_usdc=baseline_volume_usdc,
            spread_bps=spread_bps,
            max_allowed_spread_bps=self.config.max_allowed_spread_bps,
            reason=(
                "Volume spiked with bullish momentum "
                f"(price +{candle_metrics.retr_pct:.2f}%, body {candle_metrics.body_ratio:.2f})"
            ),
            created_at=snapshot.received_at,
        )

    @staticmethod
    def _level_liquidity_usdc(level: OrderBookLevel) -> Decimal:
        return level.price * level.quantity

    def _top_of_book_liquidity_usdc(self, snapshot: MarketSnapshot) -> tuple[Decimal, Decimal]:
        assert snapshot.bid is not None and snapshot.ask is not None
        return (
            self._level_liquidity_usdc(snapshot.bid),
            self._level_liquidity_usdc(snapshot.ask),
        )

    def _append_trade(self, snapshot: MarketSnapshot) -> None:
        assert snapshot.trade_price is not None
        samples = self._samples[snapshot.symbol]
        volume_usdc = snapshot.trade_quantity * snapshot.trade_price
        samples.append(
            TradeSample(
                timestamp=snapshot.event_time,
                price=snapshot.trade_price,
                volume_usdc=volume_usdc,
            )
        )
        cutoff = snapshot.event_time - timedelta(seconds=self.config.baseline_window_seconds)
        while samples and samples[0].timestamp < cutoff:
            samples.popleft()

    def _volume_since(self, symbol: str, now: datetime, seconds: int) -> Decimal:
        cutoff = now - timedelta(seconds=seconds)
        return sum((sample.volume_usdc for sample in self._samples[symbol] if sample.timestamp >= cutoff), Decimal("0"))

    def _is_volume_buffer_warmed(self, symbol: str, now: datetime) -> bool:
        samples = self._samples[symbol]
        if not samples:
            return False
        history_seconds = (now - samples[0].timestamp).total_seconds()
        return history_seconds > self.config.volume_window_seconds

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
        baseline_total = sum((sample.volume_usdc for sample in baseline_samples), Decimal("0"))
        baseline_seconds = self.config.baseline_window_seconds - self.config.volume_window_seconds
        windows = Decimal(baseline_seconds) / Decimal(self.config.volume_window_seconds)
        return max(baseline_total / windows, self.config.min_baseline_volume)

    def _signal_candle_metrics(self, symbol: str, now: datetime) -> _SignalCandleMetrics | None:
        cutoff = now - timedelta(seconds=self.config.volume_window_seconds)
        window_samples = [sample for sample in self._samples[symbol] if sample.timestamp >= cutoff]
        if len(window_samples) < 2:
            return None

        open_price = window_samples[0].price
        close_price = window_samples[-1].price
        high_price = max(sample.price for sample in window_samples)
        low_price = min(sample.price for sample in window_samples)

        retr_pct = (close_price - open_price) / open_price * Decimal("100")
        price_range = high_price - low_price
        body_ratio = abs(close_price - open_price) / price_range if price_range > Decimal("0") else Decimal("0")

        logger.debug(
            "Calc [%s]: signal candle retr_pct=%.4f body_ratio=%.4f bullish=%s",
            symbol,
            retr_pct,
            body_ratio,
            close_price > open_price,
        )

        return _SignalCandleMetrics(
            retr_pct=retr_pct,
            body_ratio=body_ratio,
            is_bullish=close_price > open_price,
        )
