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


def _get_symbols(name: str, default: str) -> tuple[str, ...]:
    return tuple(symbol.strip() for symbol in os.getenv(name, default).split(",") if symbol.strip())


class BotSettings(BaseModel):
    symbols: tuple[str, ...] = ("USDT/USDC", "PAXG/USDT")
    log_level: str = "INFO"

    binance_api_key: SecretStr | None = None
    binance_api_secret: SecretStr | None = None
    bot_dry_run: bool = True
    binance_testnet: bool = True
    enable_live_trading: bool = False
    default_order_usdt_amount: Decimal = Field(default=Decimal("25.0"), gt=Decimal("0"))

    volume_spike_multiplier: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    min_recent_volume_usdt: Decimal = Field(default=Decimal("500.0"), ge=Decimal("0"))
    taker_fee_bps: Decimal = Field(default=Decimal("10"), ge=Decimal("0"))
    max_allowed_spread_bps: Decimal = Field(default=Decimal("5.0"), ge=Decimal("0"))

    api_latency_limit_ms: int = Field(default=1500, gt=0)
    max_balance_loss_pct: Decimal = Field(default=Decimal("2.0"), gt=Decimal("0"))
    max_consecutive_cancellations: int = Field(default=3, gt=0)
    balance_check_interval_seconds: int = Field(default=15, gt=0)

    initial_sl_pct: Decimal = Field(default=Decimal("0.98"), gt=Decimal("0"))
    trailing_callback_pct: Decimal = Field(default=Decimal("0.005"), gt=Decimal("0"))
    trailing_arm_pct: Decimal = Field(default=Decimal("0.003"), ge=Decimal("0"))
    re_entry_cooldown_seconds: int = Field(default=30, ge=0)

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
            symbols=_get_symbols("BOT_SYMBOLS", "USDT/USDC,PAXG/USDT"),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            binance_api_key=os.getenv("BINANCE_API_KEY") or None,
            binance_api_secret=os.getenv("BINANCE_API_SECRET") or None,
            bot_dry_run=_get_bool("BOT_DRY_RUN", True),
            binance_testnet=_get_bool("BINANCE_TESTNET", True),
            enable_live_trading=_get_bool("ENABLE_LIVE_TRADING", False),
            default_order_usdt_amount=_get_decimal("DEFAULT_ORDER_USDT_AMOUNT", "25.0"),
            volume_spike_multiplier=_get_decimal("VOLUME_SPIKE_MULTIPLIER", "2.0"),
            min_recent_volume_usdt=_get_decimal("MIN_RECENT_VOLUME_USDT", "500.0"),
            taker_fee_bps=_get_decimal("TAKER_FEE_BPS", "10"),
            max_allowed_spread_bps=_get_decimal("MAX_ALLOWED_SPREAD_BPS", "5.0"),
            api_latency_limit_ms=int(os.getenv("API_LATENCY_LIMIT_MS", "1500")),
            max_balance_loss_pct=_get_decimal("MAX_BALANCE_LOSS_PCT", "2.0"),
            max_consecutive_cancellations=int(os.getenv("MAX_CONSECUTIVE_CANCELLATIONS", "3")),
            balance_check_interval_seconds=int(os.getenv("BALANCE_CHECK_INTERVAL_SECONDS", "15")),
            initial_sl_pct=_get_decimal("INITIAL_SL_PCT", "0.98"),
            trailing_callback_pct=_get_decimal("TRAILING_CALLBACK_PCT", "0.005"),
            trailing_arm_pct=_get_decimal("TRAILING_ARM_PCT", "0.003"),
            re_entry_cooldown_seconds=int(os.getenv("RE_ENTRY_COOLDOWN_SECONDS", "30")),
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
