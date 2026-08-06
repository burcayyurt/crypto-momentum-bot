from __future__ import annotations

import asyncio
import logging
from decimal import Decimal, ROUND_DOWN
from typing import Any

import aiohttp
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)


class SymbolExchangeFilters(BaseModel):
    symbol: str
    tick_size: Decimal = Field(gt=Decimal("0"))
    step_size: Decimal = Field(gt=Decimal("0"))
    min_qty: Decimal = Field(ge=Decimal("0"))
    max_qty: Decimal | None = None
    min_notional: Decimal = Field(ge=Decimal("0"))


class NormalizedOrder(BaseModel):
    symbol: str
    amount: Decimal = Field(gt=Decimal("0"))
    price: Decimal | None = Field(default=None, gt=Decimal("0"))


class FilterValidationError(Exception):
    def __init__(self, symbol: str, message: str) -> None:
        self.symbol = symbol
        self.message = message
        super().__init__(message)


def ccxt_symbol_to_binance(symbol: str) -> str:
    return symbol.replace("/", "").upper()


def round_down_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        return value
    steps = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return steps * step


def _parse_filter_value(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    return Decimal(text)


def parse_symbol_filters(symbol: str, filters: list[dict[str, Any]]) -> SymbolExchangeFilters:
    tick_size = Decimal("0")
    step_size = Decimal("0")
    min_qty = Decimal("0")
    max_qty: Decimal | None = None
    min_notional = Decimal("0")

    for entry in filters:
        filter_type = str(entry.get("filterType", ""))
        if filter_type == "PRICE_FILTER":
            tick_size = _parse_filter_value(entry.get("tickSize")) or tick_size
        elif filter_type in {"LOT_SIZE", "MARKET_LOT_SIZE"}:
            lot_step = _parse_filter_value(entry.get("stepSize")) or Decimal("0")
            if lot_step > step_size:
                step_size = lot_step
            lot_min_qty = _parse_filter_value(entry.get("minQty")) or Decimal("0")
            if lot_min_qty > min_qty:
                min_qty = lot_min_qty
            lot_max_qty = _parse_filter_value(entry.get("maxQty"))
            if lot_max_qty is not None:
                max_qty = lot_max_qty if max_qty is None else min(max_qty, lot_max_qty)
        elif filter_type in {"MIN_NOTIONAL", "NOTIONAL"}:
            min_notional = _parse_filter_value(entry.get("minNotional")) or min_notional

    if tick_size <= 0:
        tick_size = Decimal("0.00000001")
    if step_size <= 0:
        step_size = Decimal("0.00000001")

    return SymbolExchangeFilters(
        symbol=symbol,
        tick_size=tick_size,
        step_size=step_size,
        min_qty=min_qty,
        max_qty=max_qty,
        min_notional=min_notional,
    )


class BinanceExchangeInfoClient:
    def __init__(self, rest_base_url: str, request_timeout_seconds: float = 10.0) -> None:
        self.rest_base_url = rest_base_url.rstrip("/")
        self.request_timeout_seconds = request_timeout_seconds

    async def fetch_symbol_filters(self, symbols: tuple[str, ...]) -> dict[str, SymbolExchangeFilters]:
        url = f"{self.rest_base_url}/api/v3/exchangeInfo"
        wanted = {ccxt_symbol_to_binance(symbol) for symbol in symbols}
        timeout = aiohttp.ClientTimeout(total=self.request_timeout_seconds)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url) as response:
                if response.status != 200:
                    body = await response.text()
                    raise RuntimeError(f"exchangeInfo HTTP {response.status}: {body[:200]}")
                payload = await response.json(content_type=None)

        binance_to_ccxt = {ccxt_symbol_to_binance(symbol): symbol for symbol in symbols}
        parsed: dict[str, SymbolExchangeFilters] = {}
        for entry in payload.get("symbols", []):
            binance_symbol = str(entry.get("symbol", ""))
            if binance_symbol not in wanted:
                continue
            if str(entry.get("status", "")) != "TRADING":
                continue
            ccxt_symbol = binance_to_ccxt[binance_symbol]
            parsed[ccxt_symbol] = parse_symbol_filters(ccxt_symbol, entry.get("filters", []))

        missing = [symbol for symbol in symbols if symbol not in parsed]
        if missing:
            raise RuntimeError(f"exchangeInfo missing symbols: {', '.join(missing)}")

        return parsed


class BinanceFilterStore:
    def __init__(self, rest_base_url: str, request_timeout_seconds: float = 10.0) -> None:
        self._client = BinanceExchangeInfoClient(rest_base_url, request_timeout_seconds)
        self._lock = asyncio.Lock()
        self._filters: dict[str, SymbolExchangeFilters] = {}

    async def load(self, symbols: tuple[str, ...]) -> None:
        filters = await self._client.fetch_symbol_filters(symbols)
        async with self._lock:
            self._filters = filters
        logger.info("Loaded Binance exchange filters for %d symbols", len(filters))

    def normalize_order(
        self,
        symbol: str,
        amount: Decimal,
        price: Decimal | None,
    ) -> NormalizedOrder:
        filters = self._filters.get(symbol)
        if filters is None:
            raise FilterValidationError(symbol, f"No exchange filters loaded for {symbol}")

        normalized_amount = round_down_to_step(amount, filters.step_size)
        normalized_price = round_down_to_step(price, filters.tick_size) if price is not None else None

        if normalized_amount <= 0:
            raise FilterValidationError(
                symbol,
                f"Amount {amount} below step size {filters.step_size} after STEP_SIZE rounding",
            )
        if normalized_amount < filters.min_qty:
            raise FilterValidationError(
                symbol,
                f"Amount {normalized_amount} below minQty {filters.min_qty}",
            )
        if filters.max_qty is not None and normalized_amount > filters.max_qty:
            raise FilterValidationError(symbol, f"Amount {normalized_amount} above maxQty {filters.max_qty}")

        if normalized_price is None:
            raise FilterValidationError(symbol, "Price is required for notional validation")
        if normalized_price <= 0:
            raise FilterValidationError(symbol, f"Invalid price {price} after TICK_SIZE rounding")

        notional = normalized_amount * normalized_price
        if filters.min_notional > 0 and notional < filters.min_notional:
            raise FilterValidationError(
                symbol,
                f"Notional {notional} below minNotional {filters.min_notional}",
            )

        return NormalizedOrder(symbol=symbol, amount=normalized_amount, price=normalized_price)

    def normalize_sell_amount(self, symbol: str, amount: Decimal) -> Decimal:
        filters = self._filters.get(symbol)
        if filters is None:
            raise FilterValidationError(symbol, f"No exchange filters loaded for {symbol}")

        normalized_amount = round_down_to_step(amount, filters.step_size)
        if normalized_amount <= 0:
            raise FilterValidationError(
                symbol,
                f"Amount {amount} below step size {filters.step_size} after STEP_SIZE rounding",
            )
        if normalized_amount < filters.min_qty:
            raise FilterValidationError(
                symbol,
                f"Amount {normalized_amount} below minQty {filters.min_qty}",
            )
        if filters.max_qty is not None and normalized_amount > filters.max_qty:
            raise FilterValidationError(symbol, f"Amount {normalized_amount} above maxQty {filters.max_qty}")
        return normalized_amount

    def normalize_sell_order(
        self,
        symbol: str,
        amount: Decimal,
        price: Decimal | None,
    ) -> NormalizedOrder:
        filters = self._filters.get(symbol)
        if filters is None:
            raise FilterValidationError(symbol, f"No exchange filters loaded for {symbol}")

        normalized_amount = self.normalize_sell_amount(symbol, amount)
        normalized_price = round_down_to_step(price, filters.tick_size) if price is not None else None
        if normalized_price is not None and filters.min_notional > 0:
            notional = normalized_amount * normalized_price
            if notional < filters.min_notional:
                raise FilterValidationError(
                    symbol,
                    f"Notional {notional} below minNotional {filters.min_notional}",
                )
        return NormalizedOrder(symbol=symbol, amount=normalized_amount, price=normalized_price)

    def round_down_amount(self, symbol: str, amount: Decimal) -> Decimal:
        filters = self._filters.get(symbol)
        if filters is None:
            return amount
        return round_down_to_step(amount, filters.step_size)

    def min_qty(self, symbol: str) -> Decimal:
        filters = self._filters.get(symbol)
        if filters is None:
            return Decimal("0")
        return filters.min_qty

    def min_notional(self, symbol: str) -> Decimal:
        filters = self._filters.get(symbol)
        if filters is None:
            return Decimal("0")
        return filters.min_notional
