import json
import os
import time
from decimal import Decimal

from confluent_kafka import OFFSET_END, Consumer, TopicPartition
from confluent_kafka.admin._metadata import ClusterMetadata

from tickplant.models import Quote


def main() -> None:
    topic = os.environ.get("KAFKA_TOPIC_QUOTES", "md.quotes")
    consumer = Consumer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": "live-quotes",
            "enable.auto.commit": False,
        }
    )
    metadata: ClusterMetadata = consumer.list_topics(topic)
    partitions = metadata.topics[topic].partitions
    consumer.assign([TopicPartition(topic, partition, OFFSET_END) for partition in partitions])

    latest: dict[str, Quote] = {}
    next_print = time.monotonic() + 1
    try:
        while True:
            if time.monotonic() >= next_print:
                for symbol, quote in sorted(latest.items()):
                    bid = Decimal(quote.bid)
                    ask = Decimal(quote.ask)
                    print(
                        f"{symbol:<8} bid {bid:>12} ask {ask:>12} "
                        f"spread {ask - bid:>8} mid {(bid + ask) / 2:>14}"
                    )
                next_print += 1

            message = consumer.poll(0.1)
            if message is None:
                continue
            if message.error():
                print(f"kafka error: {message.error()}")
                continue
            value = message.value()
            if value is None:
                continue

            quote = Quote(**json.loads(value))
            latest[quote.symbol] = quote
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
