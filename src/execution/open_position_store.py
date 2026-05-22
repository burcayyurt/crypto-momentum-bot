from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from pydantic import BaseModel, Field

from src.execution.position import Position

logger = logging.getLogger(__name__)


class OpenPositionsFile(BaseModel):
    version: int = 1
    positions: list[Position] = Field(default_factory=list)


class OpenPositionStore:
    """Persists open positions to disk for crash recovery."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = asyncio.Lock()
        self._positions: dict[str, Position] = {}

    async def load(self) -> dict[str, Position]:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            await self._write_file(OpenPositionsFile())
            logger.info("Created empty open positions file at %s", self.path)
            self._positions = {}
            return {}

        def _read() -> tuple[OpenPositionsFile, bool]:
            raw = self.path.read_text(encoding="utf-8")
            if not raw.strip():
                return OpenPositionsFile(), True
            return OpenPositionsFile.model_validate_json(raw), False

        history, rewrite_empty = await asyncio.to_thread(_read)
        self._positions = {position.symbol: position for position in history.positions}
        if rewrite_empty:
            await self._write_file(OpenPositionsFile())
        logger.info("Loaded %d open position(s) from %s", len(self._positions), self.path)
        return dict(self._positions)

    async def upsert(self, position: Position) -> None:
        async with self._lock:
            self._positions[position.symbol] = position
            await self._write_file(OpenPositionsFile(positions=list(self._positions.values())))

    async def remove(self, symbol: str) -> None:
        async with self._lock:
            if symbol not in self._positions:
                return
            del self._positions[symbol]
            await self._write_file(OpenPositionsFile(positions=list(self._positions.values())))
            logger.info("Removed open position record for %s from %s", symbol, self.path)

    async def _write_file(self, payload: OpenPositionsFile) -> None:
        def _write() -> None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(payload.model_dump_json(indent=2), encoding="utf-8")

        await asyncio.to_thread(_write)
