import asyncio
import json
from pathlib import Path

import websockets

URL = "wss://advanced-trade-ws.coinbase.com"
PRODUCTS = ["BTC-USD", "ETH-USD"]
OUTPUT = Path("data/coinbase.txt")


async def main() -> None:
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("a") as out:
        async with websockets.connect(URL, max_size=10 * 1024 * 1024) as ws:
            await ws.send(json.dumps({"type": "subscribe", "channel": "heartbeats"}))
            await ws.send(
                json.dumps({"type": "subscribe", "channel": "ticker", "product_ids": ["BTC-USD"]})
            )
            async for raw in ws:
                print(raw)
                out.write(raw + "\n")
                out.flush()


if __name__ == "__main__":
    asyncio.run(main())
