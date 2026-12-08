import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import websockets
from websockets.exceptions import WebSocketException

from tickplant.models import Quote, Trade

logger = logging.getLogger(__name__)

VENUE = "coinbase"
URL = "wss://advanced-trade-ws.coinbase.com"
TAKER_SIDE = {"BUY": "sell", "SELL": "buy"}


async def stream(symbols: list[str], url: str = URL) -> AsyncIterator[tuple[str | bytes, int]]:
    delay = 1
    while True:
        try:
            async with websockets.connect(url, max_size=10 * 1024 * 1024) as websocket:
                await websocket.send(json.dumps({"type": "subscribe", "channel": "heartbeats"}))
                for channel in ("ticker", "market_trades"):
                    subscription = {"type": "subscribe", "channel": channel, "product_ids": symbols}
                    await websocket.send(json.dumps(subscription))
                logger.info("subscribed to %s", symbols)
                delay = 1
                async for raw in websocket:
                    yield raw, time.time_ns()
        except (OSError, TimeoutError, WebSocketException) as error:
            logger.warning("connection lost: %r", error)
        logger.info("reconnecting in %ss", delay)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


def parse(raw: str | bytes, received_at: int) -> list[Quote | Trade]:
    message = json.loads(raw)
    if message.get("type") == "error":
        raise RuntimeError(f"coinbase error: {message.get('message')}")

    records: list[Quote | Trade] = []

    if message.get("channel") == "ticker":
        exchange_time = to_nanoseconds(message["timestamp"])
        for event in message["events"]:
            for ticker in event["tickers"]:
                records.append(
                    Quote(
                        venue=VENUE,
                        symbol=ticker["product_id"],
                        bid=ticker["best_bid"],
                        ask=ticker["best_ask"],
                        bid_size=ticker["best_bid_quantity"],
                        ask_size=ticker["best_ask_quantity"],
                        exchange_ts=exchange_time,
                        recv_ts=received_at,
                    )
                )

    elif message.get("channel") == "market_trades":
        for event in message["events"]:
            for trade in sorted(event["trades"], key=lambda trade: int(trade["trade_id"])):
                records.append(
                    Trade(
                        venue=VENUE,
                        symbol=trade["product_id"],
                        trade_id=trade["trade_id"],
                        price=trade["price"],
                        size=trade["size"],
                        taker_side=TAKER_SIDE[trade["side"]],
                        exchange_ts=to_nanoseconds(trade["time"]),
                        recv_ts=received_at,
                    )
                )

    return records


def to_nanoseconds(timestamp: str) -> int:
    seconds, _, fraction = timestamp.removesuffix("Z").partition(".")
    whole_seconds = datetime.fromisoformat(seconds).replace(tzinfo=UTC)
    return int(whole_seconds.timestamp()) * 1_000_000_000 + int(fraction.ljust(9, "0")[:9])
