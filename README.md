# Crypto Momentum Bot

`crypto-momentum-bot` is a standalone async Python bot focused on spread and volume momentum conditions on Binance. It does not depend on Freqtrade and does not use LLM or sentiment analysis in the trading loop.

Default mode is safe: the bot listens to live Binance data, generates signals, and simulates orders in dry-run mode.

## Architecture

- `src/core/config.py`: environment parsing and live-trading safety guard.
- `src/core/sanity_check.py`: Binance ping, Telegram `getMe`, execution mode, kill switch state, and Telegram kill command polling.
- `src/data/binance_ws.py`: depth@100ms + trade, U/u sequence validation, REST resync, monotonic heartbeat.
- `src/strategy/spread_calc.py`: volume spike, tight spread (`MAX_ALLOWED_SPREAD_BPS`), top-of-book depth check.
- `src/risk/kill_switch.py`: API latency, balance drawdown, consecutive cancellations, manual and Telegram kill switch.
- `src/execution/order_engine.py`: LIMIT IOC entries, Binance filters, async `ccxt` execution (dry-run default).
- `src/execution/open_position_store.py`: crash recovery via `data/open_positions.json`.
- `src/execution/position.py`: Data models for open positions and trade results (PnL).
- `src/execution/position_manager.py`: Manages open positions, triggers Stop Loss and Trailing Stop logic.
- `src/main.py`: async queue pipeline and worker orchestration.

## Exit Strategy & PnL Tracking

The bot automatically manages open positions to protect your capital and lock in profits:

- **Initial Stop Loss:** Floor at `entry_price * INITIAL_SL_PCT` (e.g. `0.98` = 2% below entry).
- **Trailing Stop:** After price rises by `TRAILING_ARM_PCT` above entry, the stop follows the peak: `max(initial_stop, highest * (1 - TRAILING_CALLBACK_PCT))`. When price pulls back to that level, the bot sells (often labeled `TRAILING_STOP`).
- **Re-entry cooldown:** After a close, the same symbol waits `RE_ENTRY_COOLDOWN_SECONDS` before a new buy.
- **PnL Tracking:** Every closed trade reports realized PnL via Telegram (includes peak and stop level).

```env
INITIAL_SL_PCT=0.98              # multiplier: 0.98 => 2% max loss floor from entry
TRAILING_CALLBACK_PCT=0.005        # 0.5% pullback from peak (decimal fraction; or use 0.5 for percent points)
TRAILING_ARM_PCT=0.003             # trailing activates after +0.3% above entry (same unit rules)
BREAK_EVEN_TRIGGER_PCT=0.5         # percent points: 0.5 => +0.5% peak gain triggers break-even stop
RE_ENTRY_COOLDOWN_SECONDS=30
```

Exit priority on each market tick: **stop / break-even / trailing first**, then momentum fade, then position timeout.

## Setup

```bash
cp .env.example .env
docker compose build
```

Review `.env` before running. The safe defaults are:

```env
BOT_DRY_RUN=true
BINANCE_TESTNET=true
ENABLE_LIVE_TRADING=false
```

## Run

```bash
docker compose up -d
docker compose logs -f crypto-momentum-bot
```

Local run:

```bash
python -m src.main
```

## Manual Kill Switch

Telegram polling is disabled by default. To enable it:

```env
TELEGRAM_BOT_TOKEN=your-token
TELEGRAM_CHAT_ID=your-chat-id
TELEGRAM_POLL_ENABLED=true
```

Then send commands to the bot:

```text
/stats      # Win rate, total PnL, winning/losing trade counts
/trades     # Last 10 closed trades
/positions  # Active open positions
/help       # Command list
/kill       # Kill switch (stop the bot)
/stop
```

Closed trades are persisted to `data/trade_history.json` (`TRADE_HISTORY_PATH`). Open positions are written to `data/open_positions.json` (`OPEN_POSITIONS_PATH`) on every buy and restored on startup. Use Docker volume `./data:/app/data`.

## Live Trading Guard

Live trading requires all three settings:

```env
BOT_DRY_RUN=false
ENABLE_LIVE_TRADING=true
BINANCE_TESTNET=false
```

`BINANCE_API_KEY` and `BINANCE_API_SECRET` must also be set. If the guard is inconsistent, `BotSettings` rejects startup.

## Verification

```bash
python -m compileall src
docker compose config --quiet
docker compose build
```

Smoke test:

```bash
docker compose run --rm --no-deps --entrypoint python crypto-momentum-bot - <<'PY'
import asyncio
from decimal import Decimal
from src.core.config import BotSettings
from src.execution.order_engine import OrderEngine, OrderRequest, OrderSide
from src.risk.kill_switch import KillSwitch

async def main():
    settings = BotSettings.from_env()
    kill_switch = KillSwitch()
    engine = OrderEngine(kill_switch)
    result = await engine.submit_order(
        OrderRequest(symbol=settings.symbols[0], side=OrderSide.BUY, amount=Decimal("0.001"))
    )
    print(result.status.value, result.dry_run)

asyncio.run(main())
PY
```
