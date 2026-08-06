from __future__ import annotations

import os
from decimal import Decimal

from pydantic import BaseModel, Field, SecretStr, model_validator


def _get_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _get_decimal(name: str, default: str) -> Decimal:
    return Decimal(os.getenv(name, default))


def _get_decimal_env(primary: str, fallback: str, default: str) -> Decimal:
    value = os.getenv(primary)
    if value is None or not value.strip():
        value = os.getenv(fallback)
    if value is None or not value.strip():
        return Decimal(default)
    return Decimal(value)


_LEGACY_TRAILING_RATIO_THRESHOLD = Decimal("0.1")


def _normalize_trailing_ratio(raw: Decimal) -> Decimal:
    """Convert TRAILING_* env values to a ratio used as (1 ± ratio).

    Legacy configs use a decimal fraction (0.006 => 0.6% callback).
    Values >= 0.1 are percent points like BREAK_EVEN_* (0.6 => 0.6%).
    """
    if raw >= _LEGACY_TRAILING_RATIO_THRESHOLD:
        return raw / Decimal("100")
    return raw


def _get_trailing_ratio(name: str, default: str) -> Decimal:
    return _normalize_trailing_ratio(_get_decimal(name, default))


def _require_symbols(name: str) -> tuple[str, ...]:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        raise ValueError(f"{name} is required (comma-separated trading pairs, e.g. SOL/USDC,NEAR/USDC)")
    symbols = tuple(symbol.strip() for symbol in raw.split(",") if symbol.strip())
    if not symbols:
        raise ValueError(f"{name} must contain at least one trading pair")
    return symbols


class BotSettings(BaseModel):
    symbols: tuple[str, ...]
    log_level: str = "INFO"

    binance_api_key: SecretStr | None = None
    binance_api_secret: SecretStr | None = None
    bot_dry_run: bool = True
    binance_testnet: bool = True
    enable_live_trading: bool = False
    default_order_usdc_amount: Decimal = Field(default=Decimal("25.0"), gt=Decimal("0"))
    max_concurrent_positions: int = Field(
        default=0,
        ge=0,
        description="Max simultaneous open positions (0 = unlimited)",
    )

    volume_spike_multiplier: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    min_recent_volume_usdc: Decimal = Field(default=Decimal("500.0"), ge=Decimal("0"))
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
    taker_fee_bps: Decimal = Field(default=Decimal("10"), ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(default=Decimal("5.0"), ge=Decimal("0"))

    api_latency_limit_ms: int = Field(default=1500, gt=0)
    max_balance_loss_pct: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    max_consecutive_cancellations: int = Field(default=3, gt=0)
    balance_check_interval_seconds: int = Field(default=15, gt=0)
    drawdown_confirm_seconds: int = Field(
        default=3,
        ge=0,
        description="Wait and re-check equity before tripping on drawdown (0 = immediate trip)",
    )

    initial_sl_pct: Decimal = Field(default=Decimal("0.98"), gt=Decimal("0"))
    trailing_callback_pct: Decimal = Field(
        default=Decimal("0.005"),
        gt=Decimal("0"),
        description="Pullback ratio from peak once trailing is armed (0.006 = 0.6%; or use 0.6 for percent points)",
    )
    trailing_arm_pct: Decimal = Field(
        default=Decimal("0.003"),
        ge=Decimal("0"),
        description="Gain ratio above entry before trailing arms (0.008 = 0.8%; or use 0.8 for percent points)",
    )
    break_even_trigger_pct: Decimal = Field(default=Decimal("0.5"), ge=Decimal("0"))
    break_even_profit_pct: Decimal = Field(default=Decimal("0.1"), ge=Decimal("0"))
    re_entry_cooldown_seconds: int = Field(default=30, ge=0)
    position_timeout_minutes: int = Field(default=240, ge=0)
    momentum_fade_minutes: int = Field(default=10, ge=0)
    momentum_fade_max_peak_pct: Decimal = Field(default=Decimal("0.3"), ge=Decimal("0"))
    symbol_cooldown_minutes: int = Field(default=15, ge=0)
    position_exit_poll_seconds: int = Field(
        default=5,
        ge=0,
        description="REST bid poll interval for open positions (0 = WebSocket only)",
    )
    max_execution_slippage_pct: Decimal = Field(
        default=Decimal("0.5"),
        ge=Decimal("0"),
        description="Reject BUY if fresh REST ask exceeds signal ask by more than this percent",
    )

    market_regime_enabled: bool = True
    market_regime_btc_symbol: str = "BTC/USDC"
    market_regime_ema_period: int = Field(default=20, gt=0)
    market_regime_timeframe: str = "1h"
    market_regime_refresh_seconds: int = Field(default=90, gt=0)
    market_regime_hysteresis_pct: Decimal = Field(
        default=Decimal("0.1"),
        ge=Decimal("0"),
        description="Dead-band around the EMA (percent) to avoid bullish/bearish flicker near the crossover",
    )

    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None
    telegram_poll_enabled: bool = False
    telegram_poll_interval_seconds: int = Field(default=5, gt=0)

    sanity_check_interval_seconds: int = Field(default=60, gt=0)
    sanity_check_timeout_seconds: float = Field(default=10.0, gt=0)
    sanity_alert_debounce_seconds: int = Field(default=30, ge=0)
    trade_history_path: str = "data/trade_history.json"
    open_positions_path: str = "data/open_positions.json"

    @model_validator(mode="after")
    def validate_symbols(self) -> BotSettings:
        if not self.symbols:
            raise ValueError("BOT_SYMBOLS must contain at least one trading pair")
        return self

    @model_validator(mode="after")
    def normalize_trailing_pcts(self) -> BotSettings:
        arm = _normalize_trailing_ratio(self.trailing_arm_pct)
        callback = _normalize_trailing_ratio(self.trailing_callback_pct)
        if arm == self.trailing_arm_pct and callback == self.trailing_callback_pct:
            return self
        return self.model_copy(update={"trailing_arm_pct": arm, "trailing_callback_pct": callback})

    @model_validator(mode="after")
    def validate_live_trading_guard(self) -> BotSettings:
        if self.enable_live_trading and self.bot_dry_run:
            raise ValueError("ENABLE_LIVE_TRADING=true requires BOT_DRY_RUN=false")
        if self.enable_live_trading and self.binance_testnet:
            raise ValueError("ENABLE_LIVE_TRADING=true requires BINANCE_TESTNET=false")
        if self.enable_live_trading and (self.binance_api_key is None or self.binance_api_secret is None):
            raise ValueError("Live trading requires BINANCE_API_KEY and BINANCE_API_SECRET")
        return self

    @classmethod
    def from_env(cls) -> BotSettings:
        return cls(
            symbols=_require_symbols("BOT_SYMBOLS"),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            binance_api_key=os.getenv("BINANCE_API_KEY") or None,
            binance_api_secret=os.getenv("BINANCE_API_SECRET") or None,
            bot_dry_run=_get_bool("BOT_DRY_RUN", True),
            binance_testnet=_get_bool("BINANCE_TESTNET", True),
            enable_live_trading=_get_bool("ENABLE_LIVE_TRADING", False),
            default_order_usdc_amount=_get_decimal_env(
                "DEFAULT_ORDER_USDC_AMOUNT",
                "DEFAULT_ORDER_USDT_AMOUNT",
                "25.0",
            ),
            max_concurrent_positions=int(os.getenv("MAX_CONCURRENT_POSITIONS", "0")),
            volume_spike_multiplier=_get_decimal("VOLUME_SPIKE_MULTIPLIER", "2.0"),
            min_recent_volume_usdc=_get_decimal_env(
                "MIN_RECENT_VOLUME_USDC",
                "MIN_RECENT_VOLUME_USDT",
                "500.0",
            ),
            min_signal_candle_retr_pct=_get_decimal("MIN_SIGNAL_CANDLE_RETR_PCT", "0.8"),
            min_candle_body_ratio=_get_decimal("MIN_CANDLE_BODY_RATIO", "0.60"),
            entry_confirmation_seconds=int(os.getenv("ENTRY_CONFIRMATION_SECONDS", "5")),
            taker_fee_bps=_get_decimal("TAKER_FEE_BPS", "10"),
            max_allowed_spread_bps=_get_decimal("MAX_ALLOWED_SPREAD_BPS", "5.0"),
            api_latency_limit_ms=int(os.getenv("API_LATENCY_LIMIT_MS", "1500")),
            max_balance_loss_pct=_get_decimal("MAX_BALANCE_LOSS_PCT", "2.0"),
            max_consecutive_cancellations=int(os.getenv("MAX_CONSECUTIVE_CANCELLATIONS", "3")),
            balance_check_interval_seconds=int(os.getenv("BALANCE_CHECK_INTERVAL_SECONDS", "15")),
            drawdown_confirm_seconds=int(os.getenv("DRAWDOWN_CONFIRM_SECONDS", "3")),
            initial_sl_pct=_get_decimal("INITIAL_SL_PCT", "0.98"),
            trailing_callback_pct=_get_trailing_ratio("TRAILING_CALLBACK_PCT", "0.005"),
            trailing_arm_pct=_get_trailing_ratio("TRAILING_ARM_PCT", "0.003"),
            break_even_trigger_pct=_get_decimal("BREAK_EVEN_TRIGGER_PCT", "0.5"),
            break_even_profit_pct=_get_decimal("BREAK_EVEN_PROFIT_PCT", "0.1"),
            re_entry_cooldown_seconds=int(os.getenv("RE_ENTRY_COOLDOWN_SECONDS", "30")),
            position_timeout_minutes=int(os.getenv("POSITION_TIMEOUT_MINUTES", "240")),
            momentum_fade_minutes=int(os.getenv("MOMENTUM_FADE_MINUTES", "10")),
            momentum_fade_max_peak_pct=_get_decimal("MOMENTUM_FADE_MAX_PEAK_PCT", "0.3"),
            symbol_cooldown_minutes=int(os.getenv("SYMBOL_COOLDOWN_MINUTES", "15")),
            position_exit_poll_seconds=int(os.getenv("POSITION_EXIT_POLL_SECONDS", "5")),
            max_execution_slippage_pct=_get_decimal("MAX_EXECUTION_SLIPPAGE_PCT", "0.5"),
            market_regime_enabled=_get_bool("MARKET_REGIME_ENABLED", True),
            market_regime_btc_symbol=os.getenv("MARKET_REGIME_BTC_SYMBOL", "BTC/USDC"),
            market_regime_ema_period=int(os.getenv("MARKET_REGIME_EMA_PERIOD", "20")),
            market_regime_timeframe=os.getenv("MARKET_REGIME_TIMEFRAME", "1h"),
            market_regime_refresh_seconds=int(os.getenv("MARKET_REGIME_REFRESH_SECONDS", "90")),
            market_regime_hysteresis_pct=_get_decimal("MARKET_REGIME_HYSTERESIS_PCT", "0.1"),
            telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN") or None,
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID") or None,
            telegram_poll_enabled=_get_bool("TELEGRAM_POLL_ENABLED", False),
            telegram_poll_interval_seconds=int(os.getenv("TELEGRAM_POLL_INTERVAL_SECONDS", "5")),
            sanity_check_interval_seconds=int(os.getenv("SANITY_CHECK_INTERVAL_SECONDS", "60")),
            sanity_check_timeout_seconds=float(os.getenv("SANITY_CHECK_TIMEOUT_SECONDS", "10")),
            sanity_alert_debounce_seconds=int(os.getenv("SANITY_ALERT_DEBOUNCE_SECONDS", "30")),
            trade_history_path=os.getenv("TRADE_HISTORY_PATH", "data/trade_history.json"),
            open_positions_path=os.getenv("OPEN_POSITIONS_PATH", "data/open_positions.json"),
        )
