from __future__ import annotations

import asyncio
import logging
import time
import uuid
from decimal import Decimal
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, SecretStr

from src.execution.binance_filters import BinanceFilterStore, FilterValidationError
from src.risk.kill_switch import KillSwitch

logger = logging.getLogger(__name__)

BINANCE_REST_LIVE = "https://api.binance.com"
BINANCE_REST_TESTNET = "https://testnet.binance.vision"


class OrderSide(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderType(str, Enum):
    MARKET = "market"
    LIMIT = "limit"


class TimeInForce(str, Enum):
    GTC = "GTC"
    IOC = "IOC"
    FOK = "FOK"


class OrderStatus(str, Enum):
    DRY_RUN = "dry_run"
    SUBMITTED = "submitted"
    PARTIAL = "partial"
    CANCELED = "canceled"
    REJECTED = "rejected"


class OrderRequest(BaseModel):
    symbol: str
    side: OrderSide
    order_type: OrderType = OrderType.MARKET
    amount: Decimal = Field(gt=Decimal("0"))
    price: Decimal | None = Field(default=None, gt=Decimal("0"))
    time_in_force: TimeInForce | None = None


class OrderResult(BaseModel):
    order_id: str
    symbol: str
    side: OrderSide
    status: OrderStatus
    dry_run: bool
    requested_amount: Decimal = Field(gt=Decimal("0"))
    filled_amount: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    executed_price: Decimal | None = None
    raw: dict[str, Any] = Field(default_factory=dict)


class OrderEngineConfig(BaseModel):
    api_key: SecretStr | None = None
    api_secret: SecretStr | None = None
    dry_run: bool = True
    testnet: bool = True
    enable_live_trading: bool = False
    default_order_usdt_amount: Decimal = Field(default=Decimal("25.0"), gt=Decimal("0"))
    binance_rest_base_url: str | None = None
    exchange_info_timeout_seconds: float = Field(default=10.0, gt=0)

    @property
    def resolved_binance_rest_base_url(self) -> str:
        if self.binance_rest_base_url:
            return self.binance_rest_base_url.rstrip("/")
        return BINANCE_REST_TESTNET if self.testnet else BINANCE_REST_LIVE


class OrderEngine:
    def __init__(self, kill_switch: KillSwitch, config: OrderEngineConfig | None = None) -> None:
        self.kill_switch = kill_switch
        self.config = config or OrderEngineConfig()
        self._state_lock = asyncio.Lock()
        self._exchange: Any | None = None
        self._filter_store = BinanceFilterStore(
            self.config.resolved_binance_rest_base_url,
            self.config.exchange_info_timeout_seconds,
        )

    async def load_exchange_filters(self, symbols: tuple[str, ...]) -> None:
        await self._filter_store.load(symbols)

    async def connect(self) -> None:
        async with self._state_lock:
            await self._connect_unlocked()

    async def _connect_unlocked(self) -> None:
        if self.config.dry_run or not self.config.enable_live_trading:
            logger.info("OrderEngine starting in DRY RUN / OFFLINE mode.")
            return
        if self._exchange is not None:
            return

        logger.info("OrderEngine connecting to Binance %s...", "Testnet" if self.config.testnet else "Live")
        import ccxt.async_support as ccxt  # noqa: PLC0415

        self._exchange = ccxt.binance(
            {
                "apiKey": self.config.api_key.get_secret_value() if self.config.api_key else "",
                "secret": self.config.api_secret.get_secret_value() if self.config.api_secret else "",
                "enableRateLimit": True,
                "options": {"defaultType": "spot"},
            }
        )
        if self.config.testnet and hasattr(self._exchange, "set_sandbox_mode"):
            self._exchange.set_sandbox_mode(True)

    async def close(self) -> None:
        exchange = None
        async with self._state_lock:
            if self._exchange is not None:
                exchange = self._exchange
                self._exchange = None
        if exchange is not None:
            await exchange.close()

    def _normalize_request(self, request: OrderRequest) -> OrderRequest:
        normalized = self._filter_store.normalize_order(
            symbol=request.symbol,
            amount=request.amount,
            price=request.price,
        )
        return request.model_copy(update={"amount": normalized.amount, "price": normalized.price})

    def _build_filter_rejection(self, request: OrderRequest, reason: str, dry_run: bool) -> OrderResult:
        logger.warning("Order blocked by filters for %s %s: %s", request.side.value, request.symbol, reason)
        return OrderResult(
            order_id=f"filter-reject-{uuid.uuid4()}",
            symbol=request.symbol,
            side=request.side,
            status=OrderStatus.REJECTED,
            dry_run=dry_run,
            requested_amount=request.amount,
            filled_amount=Decimal("0"),
            executed_price=request.price,
            raw={"filter_rejection": reason},
        )

    async def submit_order(self, request: OrderRequest) -> OrderResult:
        await self.kill_switch.assert_can_execute()
        is_simulated = self.config.dry_run or not self.config.enable_live_trading

        try:
            request = self._normalize_request(request)
        except FilterValidationError as exc:
            return self._build_filter_rejection(request, exc.message, dry_run=is_simulated)

        tif = request.time_in_force.value if request.time_in_force else "default"
        logger.info(
            "Submit %s %s amount=%s price=%s type=%s tif=%s",
            request.side.value.upper(),
            request.symbol,
            request.amount,
            request.price,
            request.order_type.value,
            tif,
        )

        if is_simulated:
            await self.kill_switch.record_order_accepted()
            return OrderResult(
                order_id=f"dry-run-{uuid.uuid4()}",
                symbol=request.symbol,
                side=request.side,
                status=OrderStatus.DRY_RUN,
                dry_run=True,
                requested_amount=request.amount,
                filled_amount=request.amount,
                executed_price=request.price,
                raw=request.model_dump(mode="json"),
            )

        async with self._state_lock:
            if self._exchange is None:
                await self._connect_unlocked()
            exchange = self._exchange

        started = time.perf_counter()
        try:
            raw_order = await self._create_order(exchange, request)
        finally:
            latency_ms = (time.perf_counter() - started) * 1000
            await self.kill_switch.record_api_latency(latency_ms)

        status, filled_amount, executed_price = self._parse_order_outcome(raw_order, request)
        if status == OrderStatus.CANCELED:
            await self.kill_switch.record_order_cancelled()
        else:
            await self.kill_switch.record_order_accepted()

        return OrderResult(
            order_id=str(raw_order.get("id", "")),
            symbol=request.symbol,
            side=request.side,
            status=status,
            dry_run=False,
            requested_amount=request.amount,
            filled_amount=filled_amount,
            executed_price=executed_price,
            raw=raw_order,
        )

    async def fetch_total_balance_usdt(self) -> Decimal | None:
        async with self._state_lock:
            if self.config.dry_run or self._exchange is None:
                return None
            exchange = self._exchange
        started = time.perf_counter()
        try:
            balance = await exchange.fetch_balance()
        finally:
            await self.kill_switch.record_api_latency((time.perf_counter() - started) * 1000)
        usdt_balance = balance.get("total", {}).get("USDT")
        return Decimal(str(usdt_balance)) if usdt_balance is not None else None

    async def fetch_free_balance(self, asset: str) -> Decimal | None:
        async with self._state_lock:
            if self.config.dry_run or not self.config.enable_live_trading or self._exchange is None:
                return None
            exchange = self._exchange
        started = time.perf_counter()
        try:
            balance = await exchange.fetch_balance()
        finally:
            await self.kill_switch.record_api_latency((time.perf_counter() - started) * 1000)
        free = balance.get("free", {})
        asset_balance = free.get(asset.upper()) or free.get(asset)
        return Decimal("0") if asset_balance is None else Decimal(str(asset_balance))

    def round_holding_amount(self, symbol: str, amount: Decimal) -> Decimal:
        return self._filter_store.round_down_amount(symbol, amount)

    def min_position_qty(self, symbol: str) -> Decimal:
        return self._filter_store.min_qty(symbol)

    @staticmethod
    async def _create_order(exchange: Any, request: OrderRequest) -> dict[str, Any]:
        if request.order_type == OrderType.LIMIT and request.price is None:
            raise ValueError("Limit orders require a price")
        params: dict[str, Any] = {}
        if request.time_in_force is not None:
            params["timeInForce"] = request.time_in_force.value
        return await exchange.create_order(
            request.symbol,
            request.order_type.value,
            request.side.value,
            format(request.amount, "f"),
            format(request.price, "f") if request.price is not None else None,
            params,
        )

    @staticmethod
    def _parse_order_outcome(
        raw_order: dict[str, Any],
        request: OrderRequest,
    ) -> tuple[OrderStatus, Decimal, Decimal | None]:
        status_raw = str(raw_order.get("status", "")).lower()
        if status_raw == "rejected":
            return OrderStatus.REJECTED, Decimal("0"), None
        filled = Decimal(str(raw_order.get("filled") or 0))
        requested = Decimal(str(raw_order.get("amount") or request.amount))
        executed_price: Decimal | None = None
        if raw_order.get("average") is not None:
            executed_price = Decimal(str(raw_order["average"]))
        elif raw_order.get("price") is not None:
            executed_price = Decimal(str(raw_order["price"]))
        elif request.price is not None:
            executed_price = request.price
        if filled <= 0:
            return OrderStatus.CANCELED, Decimal("0"), executed_price
        if filled < requested:
            return OrderStatus.PARTIAL, filled, executed_price
        return OrderStatus.SUBMITTED, filled, executed_price
