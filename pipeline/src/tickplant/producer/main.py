import asyncio
import contextlib
import json
import logging
import os
import signal
from dataclasses import asdict

from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition
from prometheus_client import Counter, start_http_server

from tickplant.models import Quote, Trade
from tickplant.venues import coinbase

logger = logging.getLogger(__name__)

MESSAGES_PRODUCED = Counter(
    "tickplant_producer_messages_produced_total", "Messages delivered to Kafka", ["topic"]
)
MISSED_TRADES = Counter("tickplant_producer_missed_trades_total", "Trades missed", ["symbol"])
DELIVERY_ERRORS = Counter(
    "tickplant_producer_delivery_errors_total", "Failed Kafka deliveries", ["topic"]
)


def on_delivery(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        DELIVERY_ERRORS.labels(message.topic()).inc()
        logger.error("delivery to %s failed: %s", message.topic(), error)
        return
    MESSAGES_PRODUCED.labels(message.topic()).inc()


def is_new_trade(trade: Trade, last_trade_ids: dict[str, int]) -> bool:
    trade_id = int(trade.trade_id)
    last_trade_id = last_trade_ids.get(trade.symbol)
    if last_trade_id is not None and trade_id <= last_trade_id:
        return False
    if last_trade_id is not None and trade_id > last_trade_id + 1:
        missed = trade_id - last_trade_id - 1
        MISSED_TRADES.labels(trade.symbol).inc(missed)
        logger.warning("%s missed %d trades after %d", trade.symbol, missed, last_trade_id)
    last_trade_ids[trade.symbol] = trade_id
    return True


def last_trade_ids_in_kafka(
    bootstrap_servers: str, topic: str, lookback: int = 1000
) -> dict[str, int]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "tickplant-producer",
            "enable.auto.commit": False,
        }
    )
    last_trade_ids: dict[str, int] = {}
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        assignments = []
        end_offsets = {}
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high == low:
                continue
            assignments.append(TopicPartition(topic, partition, max(low, high - lookback)))
            end_offsets[partition] = high
        consumer.assign(assignments)
        while end_offsets:
            message = consumer.poll(10)
            if message is None:
                break
            partition = message.partition()
            offset = message.offset()
            value = message.value()
            if message.error() is not None or offset is None or value is None:
                continue
            if partition not in end_offsets:
                continue
            if offset + 1 >= end_offsets[partition]:
                del end_offsets[partition]
            trade = json.loads(value)
            trade_id = int(trade["trade_id"])
            if trade_id > last_trade_ids.get(trade["symbol"], 0):
                last_trade_ids[trade["symbol"]] = trade_id
    finally:
        consumer.close()
    for symbol, trade_id in last_trade_ids.items():
        logger.info("%s resuming after trade %d", symbol, trade_id)
    return last_trade_ids


async def run() -> None:
    symbols = os.environ.get("SYMBOLS", "BTC-USD,ETH-USD").split(",")
    url = os.environ.get("COINBASE_WS_URL", coinbase.URL)
    topics = {
        Quote: os.environ.get("KAFKA_TOPIC_QUOTES", "md.quotes"),
        Trade: os.environ.get("KAFKA_TOPIC_TRADES", "md.trades"),
    }
    for symbol in symbols:
        MISSED_TRADES.labels(symbol)
    for topic in topics.values():
        MESSAGES_PRODUCED.labels(topic)
        DELIVERY_ERRORS.labels(topic)
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
        }
    )
    last_trade_ids = last_trade_ids_in_kafka(bootstrap_servers, topics[Trade])
    try:
        async for raw, received_at in coinbase.stream(symbols, url):
            for record in coinbase.parse(raw, received_at):
                if isinstance(record, Trade) and not is_new_trade(record, last_trade_ids):
                    continue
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
    start_http_server(int(os.environ.get("METRICS_PORT", "8000")))
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
