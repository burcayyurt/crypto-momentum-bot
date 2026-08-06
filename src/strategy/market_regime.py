from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, Field

from src.core.config import BotSettings

logger = logging.getLogger(__name__)


class MarketRegimeConfig(BaseModel):
    enabled: bool = True
    btc_symbol: str = "BTC/USDC"
    ema_period: int = Field(default=20, gt=0)
    timeframe: str = "1h"
    refresh_seconds: int = Field(default=90, gt=0)
    ohlcv_limit: int = Field(default=50, gt=0)
    use_testnet: bool = False
    hysteresis_pct: Decimal = Field(default=Decimal("0.1"), ge=Decimal("0"))


def compute_ema(closes: list[Decimal], period: int) -> Decimal:
    if len(closes) < period:
        raise ValueError(f"Need at least {period} closes to compute EMA{period}, got {len(closes)}")

    multiplier = Decimal(2) / Decimal(period + 1)
    ema = sum(closes[:period]) / Decimal(period)
    for close in closes[period:]:
        ema = (close * multiplier) + (ema * (Decimal(1) - multiplier))
    return ema


class MarketRegimeFilter:
    def __init__(self, settings: BotSettings) -> None:
        self.config = MarketRegimeConfig(
            enabled=settings.market_regime_enabled,
            btc_symbol=settings.market_regime_btc_symbol,
            ema_period=settings.market_regime_ema_period,
            timeframe=settings.market_regime_timeframe,
            refresh_seconds=settings.market_regime_refresh_seconds,
            use_testnet=settings.binance_testnet,
            hysteresis_pct=settings.market_regime_hysteresis_pct,
        )
        self._lock = asyncio.Lock()
        self._exchange: Any | None = None
        self._is_market_bullish = False
        self._btc_price: Decimal | None = None
        self._ema_value: Decimal | None = None
        self._last_updated: datetime | None = None

    @property
    def is_market_bullish(self) -> bool:
        if not self.config.enabled:
            return True
        return self._is_market_bullish

    @property
    def btc_price(self) -> Decimal | None:
        return self._btc_price

    @property
    def ema_value(self) -> Decimal | None:
        return self._ema_value

    @property
    def last_updated(self) -> datetime | None:
        return self._last_updated

    async def close(self) -> None:
        exchange = self._exchange
        self._exchange = None
        if exchange is not None:
            await exchange.close()

    async def _ensure_exchange(self) -> Any:
        if self._exchange is not None:
            return self._exchange

        import ccxt.async_support as ccxt  # noqa: PLC0415

        exchange = ccxt.binance(
            {
                "enableRateLimit": True,
                "options": {"defaultType": "spot"},
            }
        )
        if self.config.use_testnet and hasattr(exchange, "set_sandbox_mode"):
            exchange.set_sandbox_mode(True)
        await exchange.load_markets()
        self._exchange = exchange
        return exchange

    async def refresh(self) -> None:
        if not self.config.enabled:
            async with self._lock:
                self._is_market_bullish = True
            return

        exchange = await self._ensure_exchange()
        symbol = self.config.btc_symbol
        limit = max(self.config.ohlcv_limit, self.config.ema_period + 5)

        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe=self.config.timeframe, limit=limit)
        if not ohlcv:
            logger.warning("Market regime refresh skipped: no OHLCV data for %s", symbol)
            return

        closes = [Decimal(str(candle[4])) for candle in ohlcv if len(candle) >= 5]
        if len(closes) < self.config.ema_period:
            logger.warning(
                "Market regime refresh skipped: insufficient OHLCV closes for %s (%d/%d)",
                symbol,
                len(closes),
                self.config.ema_period,
            )
            return

        ema_value = compute_ema(closes, self.config.ema_period)
        ticker = await exchange.fetch_ticker(symbol)
        last_price = ticker.get("last")
        if last_price is None:
            logger.warning("Market regime refresh skipped: ticker last price missing for %s", symbol)
            return

        btc_price = Decimal(str(last_price))
        # Hysteresis dead-band around the EMA to stop bullish/bearish flicker
        # when price hovers right at the crossover. Flipping bullish requires
        # clearing the upper band; flipping bearish requires breaking the lower
        # band. Inside the band the previous regime is retained.
        buffer = ema_value * (self.config.hysteresis_pct / Decimal("100"))
        upper_band = ema_value + buffer
        lower_band = ema_value - buffer
        updated_at = datetime.now(timezone.utc)

        async with self._lock:
            previous = self._is_market_bullish
            if previous:
                is_bullish = btc_price >= lower_band
            else:
                is_bullish = btc_price > upper_band
            self._is_market_bullish = is_bullish
            self._btc_price = btc_price
            self._ema_value = ema_value
            self._last_updated = updated_at

        logger.info(
            "Market regime updated: %s price=%s EMA%d(%s)=%s bullish=%s",
            symbol,
            btc_price,
            self.config.ema_period,
            self.config.timeframe,
            ema_value,
            is_bullish,
        )
        if previous != is_bullish:
            logger.warning(
                "Market regime changed: bullish %s -> %s (%s vs EMA%d %s)",
                previous,
                is_bullish,
                btc_price,
                self.config.ema_period,
                ema_value,
            )
