from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import aiohttp
from pydantic import BaseModel, Field, computed_field
from websockets.asyncio.client import connect

logger = logging.getLogger(__name__)

BINANCE_REST_LIVE = "https://api.binance.com"
BINANCE_REST_TESTNET = "https://testnet.binance.vision"
BINANCE_WS_LIVE = "wss://stream.binance.com:9443/stream?streams="
BINANCE_WS_TESTNET = "wss://testnet.binance.vision/stream?streams="


class SequenceGapError(Exception):
    """Raised when depth update U/u sequence is broken; triggers resync."""


class HeartbeatTimeoutError(Exception):
    """Raised when no WebSocket packets arrive within the heartbeat window."""


class HeartbeatMonitor:
    def __init__(self, timeout_seconds: float) -> None:
        self._timeout_seconds = timeout_seconds
        self._last_packet_at = time.monotonic()

    def record_packet(self) -> None:
        self._last_packet_at = time.monotonic()

    def is_stale(self) -> bool:
        return (time.monotonic() - self._last_packet_at) >= self._timeout_seconds

    @property
    def silence_seconds(self) -> float:
        return time.monotonic() - self._last_packet_at


@dataclass
class SymbolOrderBookState:
    snapshot_last_update_id: int | None = None
    last_update_id: int | None = None
    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    synced: bool = False


class OrderBookLevel(BaseModel):
    price: Decimal = Field(gt=Decimal("0"))
    quantity: Decimal = Field(ge=Decimal("0"))


class MarketSnapshot(BaseModel):
    symbol: str
    bid: OrderBookLevel | None = None
    ask: OrderBookLevel | None = None
    trade_quantity: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    trade_price: Decimal | None = Field(default=None, gt=Decimal("0"))
    event_time: datetime
    received_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    depth_update_id: int | None = None

    @computed_field
    @property
    def spread(self) -> Decimal | None:
        if self.bid is None or self.ask is None:
            return None
        return self.ask.price - self.bid.price

    @computed_field
    @property
    def spread_bps(self) -> Decimal | None:
        if self.bid is None or self.ask is None:
            return None
        midpoint = (self.bid.price + self.ask.price) / Decimal("2")
        if midpoint <= 0:
            return None
        return ((self.ask.price - self.bid.price) / midpoint) * Decimal("10000")


class BinanceWebSocketConfig(BaseModel):
    symbols: tuple[str, ...] = Field(min_length=1)
    websocket_base_url: str = "wss://stream.binance.com:9443/stream?streams="
    rest_base_url: str | None = None
    use_testnet_rest: bool = False
    depth_snapshot_limit: int = Field(default=100, ge=5, le=5000)
    depth_update_speed_ms: int = Field(default=100, gt=0)
    rest_timeout_seconds: float = Field(default=10.0, gt=0)
    reconnect_initial_delay_seconds: float = Field(default=1.0, gt=0)
    reconnect_max_delay_seconds: float = Field(default=30.0, gt=0)
    heartbeat_timeout_seconds: float = Field(default=10.0, gt=0)
    heartbeat_check_interval_seconds: float = Field(default=1.0, gt=0)

    @property
    def resolved_rest_base_url(self) -> str:
        if self.rest_base_url:
            return self.rest_base_url.rstrip("/")
        return BINANCE_REST_TESTNET if self.use_testnet_rest else BINANCE_REST_LIVE

    @property
    def uses_live_market_data(self) -> bool:
        return self.use_testnet_rest

    @property
    def resolved_websocket_base_url(self) -> str:
        if self.use_testnet_rest:
            return BINANCE_WS_LIVE
        return self.websocket_base_url

    @property
    def resolved_depth_rest_base_url(self) -> str:
        """REST depth must match the WebSocket venue (same lastUpdateId stream)."""
        if self.uses_live_market_data:
            return BINANCE_REST_LIVE
        return self.resolved_rest_base_url


class BinanceWebSocketFeed:
    def __init__(self, config: BinanceWebSocketConfig) -> None:
        self.config = config
        self._latest_books: dict[str, tuple[OrderBookLevel | None, OrderBookLevel | None]] = {}
        self._book_states: dict[str, SymbolOrderBookState] = {}
        # Depth events that arrive before the REST snapshot for that symbol has
        # landed. Binance's procedure is subscribe -> buffer -> snapshot -> replay;
        # without the buffer, every event in the subscribe/snapshot race window is
        # lost and the book can never reach a synced state.
        self._pending_depth: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._stopped = asyncio.Event()

    def stop(self) -> None:
        self._stopped.set()

    def _clear_local_buffers(self) -> None:
        self._latest_books.clear()
        self._book_states.clear()
        self._pending_depth.clear()
        logger.info("Cleared local order book buffers for resync")

    async def stream(self) -> AsyncIterator[MarketSnapshot]:
        delay = self.config.reconnect_initial_delay_seconds
        while not self._stopped.is_set():
            try:
                self._clear_local_buffers()
                if self.config.uses_live_market_data:
                    logger.info(
                        "Market data: live Binance WS + REST depth (testnet WS unsupported for depth@100ms)."
                    )

                async with connect(self._build_stream_url(), ping_interval=20, ping_timeout=20) as websocket:
                    logger.info(
                        "Binance websocket connected for %s (depth@%sms + trade, heartbeat=%ss)",
                        ", ".join(self.config.symbols),
                        self.config.depth_update_speed_ms,
                        self.config.heartbeat_timeout_seconds,
                    )
                    delay = self.config.reconnect_initial_delay_seconds
                    async for snapshot in self._iter_websocket_snapshots(websocket):
                        if self._stopped.is_set():
                            break
                        yield snapshot
            except SequenceGapError as exc:
                logger.warning("Order book sequence gap: %s. Resyncing via REST snapshot...", exc)
                delay = await self._backoff_before_reconnect(delay)
            except HeartbeatTimeoutError as exc:
                logger.warning("%s. Clearing buffers and reconnecting...", exc)
                delay = await self._backoff_before_reconnect(delay)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Binance websocket disconnected: %s. Reconnecting in %.1fs", exc, delay)
                delay = await self._backoff_before_reconnect(delay)

    async def _backoff_before_reconnect(self, delay: float) -> float:
        await asyncio.sleep(delay)
        return min(delay * 2, self.config.reconnect_max_delay_seconds)

    async def _iter_websocket_snapshots(self, websocket: Any) -> AsyncIterator[MarketSnapshot]:
        heartbeat = HeartbeatMonitor(self.config.heartbeat_timeout_seconds)
        heartbeat.record_packet()
        outgoing: asyncio.Queue[MarketSnapshot | None] = asyncio.Queue()
        session_closed = asyncio.Event()

        async def reader() -> None:
            try:
                async for raw_message in websocket:
                    heartbeat.record_packet()
                    if self._stopped.is_set():
                        return
                    snapshot = self._parse_message(raw_message)
                    if snapshot is not None:
                        await outgoing.put(snapshot)
            finally:
                session_closed.set()
                await outgoing.put(None)

        async def watchdog() -> None:
            while not session_closed.is_set():
                await asyncio.sleep(self.config.heartbeat_check_interval_seconds)
                if heartbeat.is_stale():
                    logger.warning(
                        "WebSocket heartbeat timeout: no packet for %.1fs (limit %.1fs)",
                        heartbeat.silence_seconds,
                        self.config.heartbeat_timeout_seconds,
                    )
                    await websocket.close()
                    raise HeartbeatTimeoutError(
                        f"No WebSocket packet for {self.config.heartbeat_timeout_seconds:.0f}s"
                    )

        reader_task = asyncio.create_task(reader())
        watchdog_task = asyncio.create_task(watchdog())
        try:
            # The reader is now buffering depth events, so the snapshot can be
            # taken without losing the updates published while it is in flight.
            # Taking it before subscribing strands every actively-traded symbol.
            await self._bootstrap_from_rest_snapshots()
            while True:
                if watchdog_task.done():
                    watchdog_exc = watchdog_task.exception()
                    if watchdog_exc is not None:
                        raise watchdog_exc
                snapshot = await outgoing.get()
                if snapshot is None:
                    if watchdog_task.done():
                        watchdog_exc = watchdog_task.exception()
                        if watchdog_exc is not None:
                            raise watchdog_exc
                    break
                yield snapshot
        finally:
            session_closed.set()
            for task in (reader_task, watchdog_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(reader_task, watchdog_task, return_exceptions=True)

        for task in (reader_task, watchdog_task):
            if task.done() and not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    raise exc

    async def _bootstrap_from_rest_snapshots(self) -> None:
        await asyncio.gather(*(self._load_rest_snapshot(symbol) for symbol in self.config.symbols))
        logger.info("REST depth snapshots loaded for %d symbols", len(self.config.symbols))

    async def _load_rest_snapshot(self, symbol: str) -> None:
        binance_symbol = self._to_stream_symbol(symbol).upper()
        url = f"{self.config.resolved_depth_rest_base_url}/api/v3/depth"
        params = {"symbol": binance_symbol, "limit": str(self.config.depth_snapshot_limit)}
        timeout = aiohttp.ClientTimeout(total=self.config.rest_timeout_seconds)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, params=params) as response:
                if response.status != 200:
                    body = await response.text()
                    raise RuntimeError(f"depth snapshot HTTP {response.status} for {symbol}: {body[:200]}")
                payload = await response.json(content_type=None)

        state = SymbolOrderBookState()
        state.bids = {Decimal(price): Decimal(qty) for price, qty in payload.get("bids", [])}
        state.asks = {Decimal(price): Decimal(qty) for price, qty in payload.get("asks", [])}
        state.snapshot_last_update_id = int(payload["lastUpdateId"])
        state.last_update_id = state.snapshot_last_update_id
        state.synced = True
        self._book_states[symbol] = state
        self._replay_pending_depth(symbol)
        self._publish_top_of_book(symbol)

    def _replay_pending_depth(self, symbol: str) -> None:
        """Apply depth events buffered while the REST snapshot was in flight.

        Raises SequenceGapError when the snapshot is older than the buffered
        events (the stream moved on before the snapshot landed), which sends
        stream() through its normal resync path.
        """
        state = self._book_states[symbol]
        assert state.snapshot_last_update_id is not None
        pending = self._pending_depth.pop(symbol, [])

        applied = 0
        for data in pending:
            first_update_id = int(data["U"])
            final_update_id = int(data["u"])
            if final_update_id <= state.last_update_id:
                continue
            if first_update_id > state.last_update_id + 1:
                raise SequenceGapError(
                    f"{symbol}: buffered depth starts past snapshot "
                    f"(U={first_update_id}, expected={state.last_update_id + 1})"
                )
            self._apply_depth_levels(state.bids, data.get("b", []))
            self._apply_depth_levels(state.asks, data.get("a", []))
            state.last_update_id = final_update_id
            applied += 1

        logger.debug(
            "%s: order book synced (snapshot=%d, replayed %d/%d buffered events, head=%d)",
            symbol,
            state.snapshot_last_update_id,
            applied,
            len(pending),
            state.last_update_id,
        )

    def _build_stream_url(self) -> str:
        streams: list[str] = []
        speed = self.config.depth_update_speed_ms
        for symbol in self.config.symbols:
            stream_symbol = self._to_stream_symbol(symbol)
            streams.append(f"{stream_symbol}@depth@{speed}ms")
            streams.append(f"{stream_symbol}@trade")
        return self.config.resolved_websocket_base_url + "/".join(streams)

    def _parse_message(self, raw_message: str | bytes) -> MarketSnapshot | None:
        payload = json.loads(raw_message)
        data: dict[str, Any] = payload.get("data", payload)
        stream_name = str(payload.get("stream", ""))
        event_type = data.get("e")

        if event_type == "depthUpdate" or "@depth" in stream_name:
            return self._parse_depth_update(data)
        if event_type == "trade":
            return self._parse_trade(data)
        return None

    def _parse_depth_update(self, data: dict[str, Any]) -> MarketSnapshot | None:
        symbol = self._from_stream_symbol(str(data["s"]))
        state = self._book_states.get(symbol)
        if state is None or not state.synced or state.snapshot_last_update_id is None:
            # Snapshot still in flight; hold the event for replay instead of
            # dropping it (see _replay_pending_depth).
            self._pending_depth[symbol].append(data)
            return None

        first_update_id = int(data["U"])
        final_update_id = int(data["u"])

        # last_update_id starts at the snapshot id, so this also drops events the
        # snapshot already covers.
        if final_update_id <= state.last_update_id:
            return None

        if first_update_id > state.last_update_id + 1:
            raise SequenceGapError(
                f"{symbol}: sequence gap (U={first_update_id}, expected={state.last_update_id + 1}, u={final_update_id})"
            )
        # U <= last_update_id + 1 <= u: either the exact next event or one that
        # straddles the snapshot boundary. Both are safe to apply.

        self._apply_depth_levels(state.bids, data.get("b", []))
        self._apply_depth_levels(state.asks, data.get("a", []))
        state.last_update_id = final_update_id
        self._publish_top_of_book(symbol)

        bid, ask = self._latest_books.get(symbol, (None, None))
        return MarketSnapshot(
            symbol=symbol,
            bid=bid,
            ask=ask,
            event_time=self._event_time_from_ms(data.get("E")),
            depth_update_id=final_update_id,
        )

    def _parse_trade(self, data: dict[str, Any]) -> MarketSnapshot:
        symbol = self._from_stream_symbol(data["s"])
        bid, ask = self._latest_books.get(symbol, (None, None))
        return MarketSnapshot(
            symbol=symbol,
            bid=bid,
            ask=ask,
            trade_quantity=Decimal(data["q"]),
            trade_price=Decimal(data["p"]),
            event_time=self._event_time_from_ms(data.get("T") or data.get("E")),
        )

    @staticmethod
    def _apply_depth_levels(book: dict[Decimal, Decimal], updates: list[list[str]]) -> None:
        for price_raw, qty_raw in updates:
            price = Decimal(price_raw)
            qty = Decimal(qty_raw)
            if qty == 0:
                book.pop(price, None)
            else:
                book[price] = qty

    def _publish_top_of_book(self, symbol: str) -> None:
        state = self._book_states[symbol]
        best_bid_price = max(state.bids.keys()) if state.bids else None
        best_ask_price = min(state.asks.keys()) if state.asks else None

        bid = (
            OrderBookLevel(price=best_bid_price, quantity=state.bids[best_bid_price])
            if best_bid_price is not None
            else None
        )
        ask = (
            OrderBookLevel(price=best_ask_price, quantity=state.asks[best_ask_price])
            if best_ask_price is not None
            else None
        )
        self._latest_books[symbol] = (bid, ask)

    @staticmethod
    def _event_time_from_ms(value: Any) -> datetime:
        if value is None:
            return datetime.now(timezone.utc)
        return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)

    @staticmethod
    def _to_stream_symbol(symbol: str) -> str:
        return symbol.replace("/", "").lower()

    @staticmethod
    def _from_stream_symbol(symbol: str) -> str:
        normalized = symbol.upper()
        if normalized.endswith("USDC"):
            return f"{normalized[:-4]}/USDC"
        if normalized.endswith("USDT"):
            return f"{normalized[:-4]}/USDT"
        return normalized
