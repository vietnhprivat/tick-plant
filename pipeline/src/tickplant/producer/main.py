import asyncio
import contextlib
import json
import logging
import os
import signal
from dataclasses import asdict

from confluent_kafka import KafkaError, Message, Producer

from tickplant.models import Quote, Trade
from tickplant.venues import coinbase

logger = logging.getLogger(__name__)


def on_delivery(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        logger.error("delivery to %s failed: %s", message.topic(), error)


async def run() -> None:
    symbols = os.environ.get("SYMBOLS", "BTC-USD,ETH-USD").split(",")
    url = os.environ.get("COINBASE_WS_URL", coinbase.URL)
    topics = {
        Quote: os.environ.get("KAFKA_TOPIC_QUOTES", "md.quotes"),
        Trade: os.environ.get("KAFKA_TOPIC_TRADES", "md.trades"),
    }
    producer = Producer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
        }
    )
    try:
        async for raw, received_at in coinbase.stream(symbols, url):
            for record in coinbase.parse(raw, received_at):
                producer.produce(
                    topics[type(record)],
                    key=record.symbol,
                    value=json.dumps(asdict(record)),
                    timestamp=record.exchange_ts // 1_000_000,
                    on_delivery=on_delivery,
                )
            producer.poll(0)
    finally:
        producer.flush(10)


def main() -> None:
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
