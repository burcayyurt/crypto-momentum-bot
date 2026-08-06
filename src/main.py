from __future__ import annotations

import asyncio
import logging
import signal
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from src.core.config import BotSettings
from src.core.sanity_check import (
    HealthStatus,
    SanityChecker,
    SanityCheckerConfig,
    TelegramKillSwitchConfig,
    TelegramNotifier,
)
from src.data.binance_ws import BinanceWebSocketConfig, BinanceWebSocketFeed, MarketSnapshot, OrderBookLevel
from src.execution.order_engine import (
    OrderEngine,
    OrderEngineConfig,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from src.execution.open_position_store import OpenPositionStore
from src.execution.position_manager import PositionManager
from src.execution.trade_store import (
    TradeStore,
    format_help_message,
    format_statistics_message,
    format_trades_message,
)
from src.telegram.commands import TelegramCommandPoller, TelegramCommandType
from src.risk.kill_switch import KillSwitch, RiskConfig, RiskEventType, ExecutionLockedError
from src.strategy.market_regime import MarketRegimeFilter
from src.strategy.spread_calc import SpreadCalculator, SpreadCalculatorConfig, SpreadSignal

logger = logging.getLogger(__name__)

SIGNAL_DEBOUNCE_SECONDS = 5.0


# Third-party loggers that emit per-frame/per-request records. At LOG_LEVEL=DEBUG
# these bury the strategy's own diagnostics under WebSocket frame dumps, so pin
# them to WARNING regardless of the configured level.
_NOISY_LIBRARY_LOGGERS = (
    "websockets",
    "websockets.client",
    "aiohttp",
    "aiohttp.client",
    "asyncio",
    "ccxt",
    "ccxt.base.exchange",
    "urllib3",
)


def configure_logging(settings: BotSettings) -> None:
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    for name in _NOISY_LIBRARY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def build_feed(settings: BotSettings) -> BinanceWebSocketFeed:
    return BinanceWebSocketFeed(
        BinanceWebSocketConfig(
            symbols=settings.symbols,
            use_testnet_rest=settings.binance_testnet,
        )
    )


def build_spread_calculator(settings: BotSettings) -> SpreadCalculator:
    return SpreadCalculator(
        SpreadCalculatorConfig(
            volume_spike_multiplier=settings.volume_spike_multiplier,
            min_recent_volume_usdc=settings.min_recent_volume_usdc,
            max_allowed_spread_bps=settings.max_allowed_spread_bps,
            min_order_usdc_amount=settings.default_order_usdc_amount,
            min_signal_candle_retr_pct=settings.min_signal_candle_retr_pct,
            min_candle_body_ratio=settings.min_candle_body_ratio,
            entry_confirmation_seconds=settings.entry_confirmation_seconds,
        )
    )


def build_kill_switch(settings: BotSettings) -> KillSwitch:
    return KillSwitch(
        RiskConfig(
            api_latency_limit_ms=settings.api_latency_limit_ms,
            max_balance_loss_pct=settings.max_balance_loss_pct,
            max_consecutive_cancellations=settings.max_consecutive_cancellations,
            drawdown_confirm_seconds=settings.drawdown_confirm_seconds,
        )
    )


def build_order_engine(settings: BotSettings, kill_switch: KillSwitch) -> OrderEngine:
    return OrderEngine(
        kill_switch=kill_switch,
        config=OrderEngineConfig(
            api_key=settings.binance_api_key,
            api_secret=settings.binance_api_secret,
            dry_run=settings.bot_dry_run,
            testnet=settings.binance_testnet,
            enable_live_trading=settings.enable_live_trading,
            default_order_usdc_amount=settings.default_order_usdc_amount,
        ),
    )


def build_sanity_checker(settings: BotSettings, kill_switch: KillSwitch, order_engine: OrderEngine) -> SanityChecker:
    return SanityChecker(
        kill_switch=kill_switch,
        order_engine=order_engine,
        config=SanityCheckerConfig(
            telegram_bot_token=settings.telegram_bot_token,
            request_timeout_seconds=settings.sanity_check_timeout_seconds,
        ),
    )


async def feed_worker(feed: BinanceWebSocketFeed, market_queue: asyncio.Queue[MarketSnapshot]) -> None:
    async for snapshot in feed.stream():
        await market_queue.put(snapshot)


async def market_regime_worker(
    settings: BotSettings,
    market_regime: MarketRegimeFilter,
) -> None:
    if not settings.market_regime_enabled:
        logger.info("Market regime filter is disabled")
        return

    while True:
        try:
            await market_regime.refresh()
        except Exception as exc:
            logger.warning("Market regime refresh failed: %s", exc)
        await asyncio.sleep(settings.market_regime_refresh_seconds)


async def position_exit_monitor_worker(
    settings: BotSettings,
    order_engine: OrderEngine,
    position_manager: PositionManager,
) -> None:
    poll_seconds = settings.position_exit_poll_seconds
    if poll_seconds <= 0:
        logger.info("Position exit REST poll is disabled (WebSocket only)")
        return

    logger.info("Position exit REST poll enabled every %ss for open positions", poll_seconds)
    while True:
        await asyncio.sleep(poll_seconds)
        symbols = await position_manager.list_open_symbols()
        if not symbols:
            continue

        now = datetime.now(timezone.utc)
        for symbol in symbols:
            try:
                bid = await order_engine.fetch_best_bid_price(symbol)
                if bid is None or bid <= 0:
                    continue
                snapshot = MarketSnapshot(
                    symbol=symbol,
                    bid=OrderBookLevel(price=bid, quantity=Decimal("0")),
                    event_time=now,
                )
                await position_manager.on_market_snapshot(snapshot)
            except Exception as exc:
                logger.warning("Position exit poll failed for %s: %s", symbol, exc)


async def strategy_worker(
    spread_calculator: SpreadCalculator,
    position_manager: PositionManager,
    kill_switch: KillSwitch,
    market_regime: MarketRegimeFilter,
    market_queue: asyncio.Queue[MarketSnapshot],
    signal_queue: asyncio.Queue[SpreadSignal],
) -> None:
    last_signal_timestamp: dict[str, datetime] = {}
    while True:
        snapshot = await market_queue.get()
        try:
            await position_manager.on_market_snapshot(snapshot)
            
            signal_value = spread_calculator.on_market_snapshot(snapshot)
            if signal_value is not None:
                if kill_switch.is_locked:
                    logger.debug(
                        "Skip BUY signal for %s: kill switch locked (entries blocked, exits still active)",
                        signal_value.symbol,
                    )
                elif not market_regime.is_market_bullish:
                    logger.warning(
                        "Skipping BUY signal for %s because BTC is trading below 1H EMA 20",
                        signal_value.symbol,
                    )
                elif await position_manager.has_open_position(signal_value.symbol):
                    logger.debug(
                        "Skip BUY signal for %s: open position until exit (stop/trailing)",
                        signal_value.symbol,
                    )
                elif await position_manager.is_in_cooldown(signal_value.symbol):
                    remaining_seconds = await position_manager.cooldown_remaining_seconds(signal_value.symbol)
                    if (
                        remaining_seconds is not None
                        and remaining_seconds > position_manager.settings.re_entry_cooldown_seconds
                    ):
                        logger.warning(
                            "Skipping BUY for %s. Symbol is in %d-minute cooldown to prevent fee bleed.",
                            signal_value.symbol,
                            max(1, -(-remaining_seconds // 60)),
                        )
                    else:
                        logger.debug(
                            "Skip BUY signal for %s: re-entry cooldown active (%ss left)",
                            signal_value.symbol,
                            remaining_seconds,
                        )
                else:
                    symbol = signal_value.symbol
                    signal_at = signal_value.created_at
                    last_at = last_signal_timestamp.get(symbol)
                    if (
                        last_at is not None
                        and (signal_at - last_at).total_seconds() < SIGNAL_DEBOUNCE_SECONDS
                    ):
                        logger.debug(
                            "Skip BUY signal for %s: debounce active (%.1fs since last signal)",
                            symbol,
                            (signal_at - last_at).total_seconds(),
                        )
                    else:
                        last_signal_timestamp[symbol] = signal_at
                        logger.info(
                            "Signal %s for %s: recent_volume_usdc=%s baseline_usdc=%s spread_bps=%s max_allowed=%s",
                            signal_value.signal_type,
                            signal_value.symbol,
                            signal_value.recent_volume_usdc,
                            signal_value.baseline_volume_usdc,
                            signal_value.spread_bps,
                            signal_value.max_allowed_spread_bps,
                        )
                        await signal_queue.put(signal_value)
        finally:
            market_queue.task_done()


async def _has_sufficient_usdc_balance(order_engine: OrderEngine, symbol: str) -> bool:
    """Return False when live free USDC cannot cover the configured order notional.

    Returns True in simulated mode (balance unavailable) so dry-run is unaffected.
    A small buffer is added to cover taker fees.
    """
    free_usdc = await order_engine.fetch_free_balance("USDC")
    if free_usdc is None:
        return True
    required = order_engine.config.default_order_usdc_amount * Decimal("1.002")
    if free_usdc < required:
        logger.warning(
            "Skipping BUY for %s: insufficient free USDC (%.4f available, ~%.4f needed).",
            symbol,
            free_usdc,
            required,
        )
        return False
    return True


async def execution_worker(
    order_engine: OrderEngine,
    position_manager: PositionManager,
    kill_switch: KillSwitch,
    market_regime: MarketRegimeFilter,
    signal_queue: asyncio.Queue[SpreadSignal],
    notifier: TelegramNotifier | None = None
) -> None:
    while True:
        signal_value = await signal_queue.get()
        try:
            if kill_switch.is_locked:
                logger.debug(
                    "Skip BUY execution for %s: kill switch locked (entries blocked, exits still active)",
                    signal_value.symbol,
                )
            elif not market_regime.is_market_bullish:
                logger.warning(
                    "Skipping BUY signal for %s because BTC is trading below 1H EMA 20",
                    signal_value.symbol,
                )
            elif await position_manager.has_open_position(signal_value.symbol):
                logger.debug(
                    "Skip BUY execution for %s: position already open (queued signal drained)",
                    signal_value.symbol,
                )
            elif await position_manager.is_in_cooldown(signal_value.symbol):
                remaining_seconds = await position_manager.cooldown_remaining_seconds(signal_value.symbol)
                if (
                    remaining_seconds is not None
                    and remaining_seconds > position_manager.settings.re_entry_cooldown_seconds
                ):
                    logger.warning(
                        "Skipping BUY for %s. Symbol is in %d-minute cooldown to prevent fee bleed.",
                        signal_value.symbol,
                        max(1, -(-remaining_seconds // 60)),
                    )
                else:
                    logger.debug(
                        "Skip BUY execution for %s: re-entry cooldown active (%ss left)",
                        signal_value.symbol,
                        remaining_seconds,
                    )
            elif (
                position_manager.settings.max_concurrent_positions > 0
                and await position_manager.open_position_count()
                >= position_manager.settings.max_concurrent_positions
            ):
                logger.warning(
                    "Skipping BUY for %s: max concurrent positions reached (%d open, limit %d).",
                    signal_value.symbol,
                    await position_manager.open_position_count(),
                    position_manager.settings.max_concurrent_positions,
                )
            elif not await _has_sufficient_usdc_balance(order_engine, signal_value.symbol):
                pass
            else:
                signal_ask = signal_value.limit_price
                fresh_ask = await order_engine.fetch_best_ask_price(signal_value.symbol)
                if fresh_ask is None or fresh_ask <= 0:
                    current_ask = signal_ask
                    logger.warning(
                        "Fresh REST ask unavailable for %s; falling back to signal ask %s",
                        signal_value.symbol,
                        signal_ask,
                    )
                else:
                    current_ask = fresh_ask
                    max_slippage = position_manager.settings.max_execution_slippage_pct
                    if max_slippage > 0 and signal_ask > 0:
                        slippage_pct = ((fresh_ask - signal_ask) / signal_ask) * Decimal("100")
                        if slippage_pct > max_slippage:
                            logger.warning(
                                "WARNING: Skipping BUY for %s. Execution price (%s) is too far from "
                                "signal price (%s). Slippage exceeded %s%%.",
                                signal_value.symbol,
                                fresh_ask,
                                signal_ask,
                                max_slippage,
                            )
                            continue
                    if fresh_ask != signal_ask:
                        logger.info(
                            "Fresh REST ask for %s: %s (signal ask: %s)",
                            signal_value.symbol,
                            fresh_ask,
                            signal_ask,
                        )

                target_price = (current_ask * Decimal("1.0003")).quantize(current_ask)
                dynamic_amount = order_engine.config.default_order_usdc_amount / current_ask

                request = OrderRequest(
                    symbol=signal_value.symbol,
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    time_in_force=TimeInForce.IOC,
                    amount=dynamic_amount,
                    price=target_price,
                )
                result = await order_engine.submit_order(request)
                logger.info(
                    "Order result: %s %s filled=%s/%s",
                    result.status,
                    result.symbol,
                    result.filled_amount,
                    result.requested_amount,
                )
                is_dry_run = "[SIMULATION] " if result.dry_run else ""
                if result.status == OrderStatus.REJECTED:
                    if notifier:
                        await notifier.send_message(
                            f"❌ <b>{is_dry_run}ORDER REJECTED</b>\nSymbol: {result.symbol}\n"
                            f"LIMIT IOC @ {target_price}"
                        )
                elif result.status == OrderStatus.CANCELED:
                    if notifier:
                        await notifier.send_message(
                            f"⚠️ <b>{is_dry_run}IOC NOT FILLED</b>\nSymbol: {result.symbol}\nLimit: {target_price}"
                        )
                elif result.filled_amount > 0:
                    filled_amount = order_engine.round_holding_amount(result.symbol, result.filled_amount)
                    min_qty = order_engine.min_position_qty(result.symbol)
                    if filled_amount < min_qty:
                        logger.warning("IOC fill below minQty for %s; not opening position", result.symbol)
                    else:
                        executed_price = result.executed_price or target_price
                        initial_bid = (
                            signal_value.snapshot.bid.price
                            if signal_value.snapshot.bid is not None
                            else None
                        )
                        await position_manager.add_position(
                            symbol=result.symbol,
                            amount=filled_amount,
                            entry_price=executed_price,
                            initial_bid=initial_bid,
                        )
                        partial_note = ""
                        if result.status == OrderStatus.PARTIAL:
                            partial_note = f"\nPartial: {filled_amount}/{result.requested_amount}"
                        if notifier:
                            await notifier.send_message(
                                f"🟢 <b>{is_dry_run}BUY (LIMIT IOC)</b>\nSymbol: {result.symbol}\n"
                                f"Amount: {filled_amount}\nLimit: {target_price}\n"
                                f"Price: {executed_price}{partial_note}"
                            )
        except ExecutionLockedError as exc:
            logger.warning("Execution blocked by kill switch: %s", exc)
        except Exception as exc:
            logger.error("Execution worker error: %s", exc, exc_info=True)
            if notifier:
                await notifier.send_message(
                    f"❌ <b>CRITICAL EXECUTION ERROR</b>\nOrder submission failed:\n{exc}"
                )
        finally:
            signal_queue.task_done()


async def compute_total_equity(
    order_engine: OrderEngine,
    position_manager: PositionManager,
) -> Decimal | None:
    total_balance = await order_engine.fetch_total_balance_usdc()
    if total_balance is None:
        return None
    open_positions_value = await position_manager.open_positions_value()
    return total_balance + open_positions_value


async def balance_monitor(
    settings: BotSettings,
    order_engine: OrderEngine,
    kill_switch: KillSwitch,
    position_manager: PositionManager,
) -> None:
    async def recheck_equity() -> Decimal | None:
        return await compute_total_equity(order_engine, position_manager)

    while True:
        total_equity = await compute_total_equity(order_engine, position_manager)
        if total_equity is not None:
            await kill_switch.record_balance_snapshot(
                total_equity,
                recheck_equity=recheck_equity,
            )
        await asyncio.sleep(settings.balance_check_interval_seconds)


async def sanity_check_worker(settings: BotSettings, sanity_checker: SanityChecker, market_queue: asyncio.Queue[MarketSnapshot], signal_queue: asyncio.Queue[SpreadSignal], notifier: TelegramNotifier | None = None) -> None:
    last_fail_alert_at: float | None = None
    while True:
        market_qsize = market_queue.qsize()
        signal_qsize = signal_queue.qsize()
        logger.info("Queue Status -> Market: %d/1000, Signal: %d/100", market_qsize, signal_qsize)

        if market_qsize >= 900 or signal_qsize >= 90:
            logger.warning(
                "Deferring sanity check: queues under load (market=%d, signal=%d)",
                market_qsize,
                signal_qsize,
            )
            await asyncio.sleep(settings.sanity_check_interval_seconds)
            continue

        report = await sanity_checker.run_all()
        details = "; ".join(
            f"{result.name}={result.status.value} ({result.message})" for result in report.results
        )

        if report.status == HealthStatus.FAIL:
            logger.error("Sanity check failed: %s", details)
            now = asyncio.get_running_loop().time()
            debounce = settings.sanity_alert_debounce_seconds
            if notifier and (last_fail_alert_at is None or now - last_fail_alert_at >= debounce):
                await notifier.send_message(f"⚠️ <b>SYSTEM ALERT</b>\nSanity check failed!\nDetails: {details}")
                last_fail_alert_at = now
        elif report.status == HealthStatus.WARN:
            logger.warning("Sanity check warning: %s", details)
            last_fail_alert_at = None
        else:
            logger.info("Sanity check ok: %s", details)
            last_fail_alert_at = None
        await asyncio.sleep(settings.sanity_check_interval_seconds)
        


async def telegram_command_worker(
    settings: BotSettings,
    kill_switch: KillSwitch,
    order_engine: OrderEngine,
    trade_store: TradeStore,
    position_manager: PositionManager,
    notifier: TelegramNotifier | None,
) -> None:
    if not settings.telegram_poll_enabled or settings.telegram_bot_token is None:
        logger.info("Telegram command polling is disabled")
        return

    poller = TelegramCommandPoller(
        TelegramKillSwitchConfig(
            telegram_bot_token=settings.telegram_bot_token,
            telegram_chat_id=settings.telegram_chat_id,
            request_timeout_seconds=settings.sanity_check_timeout_seconds,
        )
    )
    while True:
        try:
            commands = await poller.poll_commands()
            for command in commands:
                if command.command == TelegramCommandType.KILL:
                    await kill_switch.trip(
                        RiskEventType.TELEGRAM_COMMAND,
                        f"Telegram kill command received from chat {command.chat_id}",
                    )
                    if notifier:
                        await notifier.send_message(
                            "🚨 <b>KILL SWITCH ACTIVE!</b>\nNew entries blocked.\n"
                            "Open positions still monitored for exit.\n"
                            "Send /unlock to resume BUY signals."
                        )
                    continue
                if command.command == TelegramCommandType.UNLOCK:
                    current_equity = await compute_total_equity(order_engine, position_manager)
                    unlocked = await kill_switch.unlock(
                        f"Telegram unlock command received from chat {command.chat_id}",
                        current_equity=current_equity,
                    )
                    if notifier:
                        if unlocked:
                            await notifier.send_message(
                                "🔓 Kill Switch uzaktan açıldı! Bot yeni alım (BUY) sinyallerini kabul etmeye tekrar başladı."
                            )
                        else:
                            await notifier.send_message(
                                "ℹ️ Kill Switch zaten açıktı. Yeni bir işlem yapılmadı."
                            )
                    continue
                if notifier is None:
                    continue
                if command.command == TelegramCommandType.STATS:
                    stats = trade_store.compute_statistics()
                    await notifier.send_message(format_statistics_message(stats))
                elif command.command == TelegramCommandType.TRADES:
                    trades = trade_store.list_trades(limit=10)
                    await notifier.send_message(format_trades_message(trades, limit=10))
                elif command.command == TelegramCommandType.POSITIONS:
                    await notifier.send_message(await position_manager.format_open_positions_message())
                elif command.command == TelegramCommandType.HELP:
                    await notifier.send_message(format_help_message())
        except Exception as exc:
            logger.warning("Telegram command polling failed: %s", exc)
        await asyncio.sleep(settings.telegram_poll_interval_seconds)


async def kill_switch_monitor(kill_switch: KillSwitch, notifier: TelegramNotifier | None = None) -> None:
    await kill_switch.wait_until_locked()
    latest_event = kill_switch.events[-1] if kill_switch.events else None
    reason = latest_event.reason if latest_event else "unknown"
    logger.critical("Kill switch locked execution: %s", reason)
    await notifier.send_message(f"🚨 <b>KILL SWITCH ACTIVE!</b>\nNew entries blocked.\nOpen positions still monitored for exit.\nReason: {reason}")

async def main() -> None:
    settings = BotSettings.from_env()
    configure_logging(settings)

    feed = build_feed(settings)
    spread_calculator = build_spread_calculator(settings)
    kill_switch = build_kill_switch(settings)
    order_engine = build_order_engine(settings, kill_switch)
    sanity_checker = build_sanity_checker(settings, kill_switch, order_engine)
    
    notifier_config = None
    if settings.telegram_bot_token:
        notifier_config = TelegramKillSwitchConfig(
            telegram_api_base_url="https://api.telegram.org",
            telegram_bot_token=settings.telegram_bot_token,
            telegram_chat_id=settings.telegram_chat_id,
            request_timeout_seconds=settings.sanity_check_timeout_seconds,
        )
    notifier = TelegramNotifier(notifier_config)

    trade_store = TradeStore(Path(settings.trade_history_path))
    open_position_store = OpenPositionStore(Path(settings.open_positions_path))
    await trade_store.load()
    await open_position_store.load()

    position_manager = PositionManager(
        settings,
        order_engine,
        trade_store,
        open_position_store,
        notifier,
    )

    async def _alert_startup_failure(exc: Exception, stage: str) -> None:
        # Any unhandled exception during startup previously crashed the
        # process silently (notifier existed but had never sent a message
        # yet), leaving any open position completely unmonitored during a
        # crash-restart loop. Alert first, then re-raise: the bot cannot
        # safely trade live in a half-initialized state, but the operator
        # must know immediately, and which stage failed.
        logger.critical("Startup failed during %s: %s", stage, exc, exc_info=True)
        await notifier.send_message(
            "🚨 <b>STARTUP FAILED</b>\n"
            f"Stage: {stage}\n"
            f"Error: {type(exc).__name__}: {exc}\n"
            "Bot is NOT running. Any open position is currently UNMONITORED.\n"
            "Check API key permissions / IP whitelist and verify positions manually."
        )

    await order_engine.load_exchange_filters(settings.symbols)
    try:
        await order_engine.connect()
    except Exception as exc:
        await _alert_startup_failure(exc, "Binance connect()")
        raise

    market_regime = MarketRegimeFilter(settings)
    if settings.market_regime_enabled:
        try:
            await market_regime.refresh()
        except Exception as exc:
            logger.warning("Initial market regime refresh failed: %s", exc)

    try:
        recovered = await position_manager.recover_positions()
    except Exception as exc:
        await _alert_startup_failure(exc, "position recovery (recover_positions)")
        raise

    market_queue: asyncio.Queue[MarketSnapshot] = asyncio.Queue(maxsize=1000)
    signal_queue: asyncio.Queue[SpreadSignal] = asyncio.Queue(maxsize=100)
    shutdown_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown_event.set)

    mode_text = "SIMULATION (Dry Run)" if settings.bot_dry_run else "LIVE TRADING"
    stats = trade_store.compute_statistics()
    recovery_line = (
        f"Recovered open positions: {len(recovered)}\n" if recovered else ""
    )
    await notifier.send_message(
        f"✅ <b>Momentum Bot Started</b>\n"
        f"Mode: {mode_text}\n"
        f"Symbols: {', '.join(settings.symbols)}\n"
        f"{recovery_line}"
        f"Stored trades: {stats.total_trades} (commands: /stats /trades /help)"
    )

    tasks = [
        asyncio.create_task(feed_worker(feed, market_queue), name="feed-worker"),
        asyncio.create_task(
            strategy_worker(
                spread_calculator,
                position_manager,
                kill_switch,
                market_regime,
                market_queue,
                signal_queue,
            ),
            name="strategy-worker",
        ),
        asyncio.create_task(
            execution_worker(order_engine, position_manager, kill_switch, market_regime, signal_queue, notifier),
            name="execution-worker",
        ),
        asyncio.create_task(
            market_regime_worker(settings, market_regime),
            name="market-regime-worker",
        ),
        asyncio.create_task(
            position_exit_monitor_worker(settings, order_engine, position_manager),
            name="position-exit-monitor",
        ),
        asyncio.create_task(
            balance_monitor(settings, order_engine, kill_switch, position_manager),
            name="balance-monitor",
        ),
        asyncio.create_task(sanity_check_worker(settings, sanity_checker, market_queue, signal_queue, notifier), name="sanity-check-worker"),
        asyncio.create_task(
            telegram_command_worker(settings, kill_switch, order_engine, trade_store, position_manager, notifier),
            name="telegram-command-worker",
        ),
        asyncio.create_task(kill_switch_monitor(kill_switch, notifier), name="kill-switch-monitor"),
    ]

    try:
        await shutdown_event.wait()
    finally:
        logger.info("Shutting down crypto momentum bot")
        feed.stop()
        await notifier.send_message("🛑 <b>Bot Shutting Down...</b>")
        await kill_switch.trip(RiskEventType.MANUAL, "Shutdown requested")
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await market_regime.close()
        await order_engine.close()

if __name__ == "__main__":
    asyncio.run(main())
