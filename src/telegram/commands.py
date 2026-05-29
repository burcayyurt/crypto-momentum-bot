from __future__ import annotations

from enum import Enum

import aiohttp

from src.core.sanity_check import TelegramKillSwitchConfig


class TelegramCommandType(str, Enum):
    KILL = "kill"
    UNLOCK = "unlock"
    STATS = "stats"
    TRADES = "trades"
    POSITIONS = "positions"
    HELP = "help"


class ParsedTelegramCommand:
    def __init__(self, command: TelegramCommandType, chat_id: str, raw_text: str) -> None:
        self.command = command
        self.chat_id = chat_id
        self.raw_text = raw_text


_STATS_ALIASES = {"/stats", "/performance", "stats"}
_TRADES_ALIASES = {"/trades", "trades"}
_HELP_ALIASES = {"/help", "help"}
_POSITIONS_ALIASES = {"/positions", "positions"}
_KILL_ALIASES = {"/kill", "/stop", "kill", "stop"}
_UNLOCK_ALIASES = {"/unlock", "unlock"}


def parse_command_text(text: str) -> TelegramCommandType | None:
    normalized = text.strip().lower()
    if not normalized:
        return None
    first_token = normalized.split()[0]
    if first_token in _KILL_ALIASES:
        return TelegramCommandType.KILL
    if first_token in _UNLOCK_ALIASES:
        return TelegramCommandType.UNLOCK
    if first_token in _STATS_ALIASES:
        return TelegramCommandType.STATS
    if first_token in _TRADES_ALIASES:
        return TelegramCommandType.TRADES
    if first_token in _POSITIONS_ALIASES:
        return TelegramCommandType.POSITIONS
    if first_token in _HELP_ALIASES:
        return TelegramCommandType.HELP
    return None


class TelegramCommandPoller:
    def __init__(self, config: TelegramKillSwitchConfig) -> None:
        self.config = config
        self._offset: int | None = None

    async def poll_commands(self) -> list[ParsedTelegramCommand]:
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
            return []

        commands: list[ParsedTelegramCommand] = []
        for update in payload.get("result", []):
            update_id = update.get("update_id")
            if isinstance(update_id, int):
                self._offset = update_id + 1
            message = update.get("message") or {}
            chat = message.get("chat") or {}
            text = str(message.get("text", "")).strip()
            chat_id = str(chat.get("id", ""))
            if self.config.telegram_chat_id and chat_id != self.config.telegram_chat_id:
                continue
            command_type = parse_command_text(text)
            if command_type is not None:
                commands.append(ParsedTelegramCommand(command_type, chat_id, text))
        return commands
