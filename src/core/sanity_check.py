from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import aiohttp
from pydantic import BaseModel, Field, SecretStr

from src.execution.order_engine import OrderEngine
from src.risk.kill_switch import KillSwitch


class HealthStatus(str, Enum):
    OK = "ok"
    WARN = "warn"
    FAIL = "fail"


class HealthCheckResult(BaseModel):
    name: str
    status: HealthStatus
    message: str
    latency_ms: float | None = Field(default=None, ge=0)
    checked_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    details: dict[str, Any] = Field(default_factory=dict)


class SanityCheckReport(BaseModel):
    status: HealthStatus
    results: tuple[HealthCheckResult, ...]
    checked_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class SanityCheckerConfig(BaseModel):
    binance_ping_url: str = "https://api.binance.com/api/v3/ping"
    telegram_api_base_url: str = "https://api.telegram.org"
    telegram_bot_token: SecretStr | None = None
    request_timeout_seconds: float = Field(default=10.0, gt=0)


class TelegramKillSwitchConfig(BaseModel):
    telegram_api_base_url: str = "https://api.telegram.org"
    telegram_bot_token: SecretStr
    telegram_chat_id: str | None = None
    request_timeout_seconds: float = Field(default=5.0, gt=0)


class SanityChecker:
    def __init__(
        self,
        kill_switch: KillSwitch,
        order_engine: OrderEngine,
        config: SanityCheckerConfig | None = None,
    ) -> None:
        self.kill_switch = kill_switch
        self.order_engine = order_engine
        self.config = config or SanityCheckerConfig()

    async def run_all(self) -> SanityCheckReport:
        binance_result, telegram_result = await asyncio.gather(
            self.check_binance(),
            self.check_telegram(),
        )
        results = (
            binance_result,
            telegram_result,
            self.check_kill_switch(),
            self.check_execution_mode(),
        )
        return SanityCheckReport(status=self._rollup_status(results), results=results)

    async def check_binance(self) -> HealthCheckResult:
        started = time.perf_counter()
        max_retries = 3
        retry_delay = 2.0
        last_error = ""

        for attempt in range(max_retries):
            try:
                timeout = aiohttp.ClientTimeout(total=self.config.request_timeout_seconds)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(self.config.binance_ping_url) as response:
                        latency_ms = (time.perf_counter() - started) * 1000
                        if response.status == 200:
                            return HealthCheckResult(
                                name="binance",
                                status=HealthStatus.OK,
                                message="Binance REST ping is healthy",
                                latency_ms=latency_ms,
                            )
                        return HealthCheckResult(
                            name="binance",
                            status=HealthStatus.FAIL,
                            message=f"Binance REST ping returned HTTP {response.status}",
                            latency_ms=latency_ms,
                        )
            except asyncio.TimeoutError:
                last_error = "Timeout exceeded"
            except Exception as exc:
                last_error = str(exc) or type(exc).__name__

            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay)

        status = HealthStatus.WARN if last_error == "Timeout exceeded" else HealthStatus.FAIL
        return HealthCheckResult(
            name="binance",
            status=status,
            message=f"Binance REST ping failed: {last_error}",
            latency_ms=(time.perf_counter() - started) * 1000,
        )

    async def check_telegram(self) -> HealthCheckResult:
        if self.config.telegram_bot_token is None:
            return HealthCheckResult(
                name="telegram",
                status=HealthStatus.WARN,
                message="Telegram bot token is not configured",
            )

        token = self.config.telegram_bot_token.get_secret_value()
        url = f"{self.config.telegram_api_base_url}/bot{token}/getMe"
        started = time.perf_counter()
        max_retries = 3
        retry_delay = 2.0
        last_error = ""

        for attempt in range(max_retries):
            try:
                timeout = aiohttp.ClientTimeout(total=self.config.request_timeout_seconds)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(url) as response:
                        payload = await response.json(content_type=None)
                        latency_ms = (time.perf_counter() - started) * 1000
                        if response.status == 200 and payload.get("ok") is True:
                            result = payload.get("result", {})
                            return HealthCheckResult(
                                name="telegram",
                                status=HealthStatus.OK,
                                message="Telegram bot is reachable",
                                latency_ms=latency_ms,
                                details={"username": result.get("username")},
                            )
                        return HealthCheckResult(
                            name="telegram",
                            status=HealthStatus.FAIL,
                            message=f"Telegram getMe returned HTTP {response.status}",
                            latency_ms=latency_ms,
                        )
            except asyncio.TimeoutError:
                last_error = "Timeout exceeded"
            except Exception as exc:
                last_error = str(exc) or type(exc).__name__

            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay)

        status = HealthStatus.WARN if last_error == "Timeout exceeded" else HealthStatus.FAIL
        return HealthCheckResult(
            name="telegram",
            status=status,
            message=f"Telegram getMe failed: {last_error}",
            latency_ms=(time.perf_counter() - started) * 1000,
        )

    def check_kill_switch(self) -> HealthCheckResult:
        if self.kill_switch.is_locked:
            latest = self.kill_switch.events[-1].reason if self.kill_switch.events else "unknown reason"
            return HealthCheckResult(
                name="kill_switch",
                status=HealthStatus.FAIL,
                message=f"Kill switch is locked: {latest}",
            )
        return HealthCheckResult(name="kill_switch", status=HealthStatus.OK, message="Kill switch is open")

    def check_execution_mode(self) -> HealthCheckResult:
        config = self.order_engine.config
        if config.dry_run:
            return HealthCheckResult(
                name="execution_mode",
                status=HealthStatus.OK,
                message="Execution is in dry-run mode",
                details={"testnet": config.testnet, "live_enabled": config.enable_live_trading},
            )
        if not config.enable_live_trading:
            return HealthCheckResult(
                name="execution_mode",
                status=HealthStatus.WARN,
                message="Dry-run is disabled but live trading is not enabled; orders will still be blocked",
                details={"testnet": config.testnet, "live_enabled": config.enable_live_trading},
            )
        return HealthCheckResult(
            name="execution_mode",
            status=HealthStatus.WARN if config.testnet else HealthStatus.OK,
            message="Live execution is enabled",
            details={"testnet": config.testnet, "live_enabled": config.enable_live_trading},
        )

    @staticmethod
    def _rollup_status(results: tuple[HealthCheckResult, ...]) -> HealthStatus:
        statuses = {result.status for result in results}
        if HealthStatus.FAIL in statuses:
            return HealthStatus.FAIL
        if HealthStatus.WARN in statuses:
            return HealthStatus.WARN
        return HealthStatus.OK


class TelegramKillSwitchPoller:
    def __init__(self, config: TelegramKillSwitchConfig) -> None:
        self.config = config
        self._offset: int | None = None

    async def poll_for_kill_command(self) -> str | None:
        token = self.config.telegram_bot_token.get_secret_value()
        url = f"{self.config.telegram_api_base_url}/bot{token}/getUpdates"
        params: dict[str, str | int] = {"timeout": 0}
        if self._offset is not None:
            params["offset"] = self._offset

        timeout = aiohttp.ClientTimeout(total=self.config.request_timeout_seconds)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, params=params) as response:
                payload = await response.json(content_type=None)

        if payload.get("ok") is not True:
            return None

        for update in payload.get("result", []):
            update_id = update.get("update_id")
            if isinstance(update_id, int):
                self._offset = update_id + 1
            message = update.get("message") or {}
            chat = message.get("chat") or {}
            text = str(message.get("text", "")).strip().lower()
            chat_id = str(chat.get("id", ""))
            if self.config.telegram_chat_id and chat_id != self.config.telegram_chat_id:
                continue
            if text in {"/kill", "/stop", "kill", "stop"}:
                return f"Telegram kill command received from chat {chat_id}"
        return None

class TelegramNotifier:
    def __init__(self, config: TelegramKillSwitchConfig | None) -> None:
        self.config = config

    async def send_message(self, text: str) -> None:
        if not self.config or not self.config.telegram_bot_token or not self.config.telegram_chat_id:
            return

        token = self.config.telegram_bot_token.get_secret_value()
        url = f"{self.config.telegram_api_base_url}/bot{token}/sendMessage"
        payload = {"chat_id": self.config.telegram_chat_id, "text": text, "parse_mode": "HTML"}
        
        try:
            timeout = aiohttp.ClientTimeout(total=self.config.request_timeout_seconds)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(url, json=payload) as response:
                    if response.status != 200:
                        err = await response.text()
                        # Avoid crashing the bot on notification failures; log only
                        pass
        except Exception:
            pass  # Swallow errors so notifications stay non-blocking
