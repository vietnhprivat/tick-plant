import logging
import os
import time
from dataclasses import astuple, fields
from threading import Event

import clickhouse_connect
from clickhouse_connect.driver.client import Client
from confluent_kafka import Consumer, KafkaException
from prometheus_client import Counter, Histogram, start_http_server

from tickplant.kafka import stop_event
from tickplant.models import (
    Bar,
    Feature,
    PaperFill,
    Quote,
    Record,
    Signal,
    Spread,
    Trade,
    from_json,
)

logger = logging.getLogger(__name__)

ROWS_INSERTED = Counter("tickplant_sink_rows_inserted_total", "Rows inserted", ["table"])
MESSAGES_SKIPPED = Counter(
    "tickplant_sink_messages_skipped_total", "Messages skipped as unparseable", ["topic"]
)
INSERT_SECONDS = Histogram("tickplant_sink_insert_seconds", "ClickHouse insert duration", ["table"])

TABLES: dict[type[Record], str] = {
    Quote: "quotes",
    Trade: "trades",
    Bar: "bars_1m",
    Spread: "spreads_1m",
    Feature: "features_10s",
    Signal: "signals_10s",
    PaperFill: "paper_fills",
}


def to_row(model: type[Record], value: bytes) -> tuple:
    return astuple(from_json(model, value))


def flush(client: Client, consumer: Consumer, buffers: dict[type[Record], list[tuple]]) -> None:
    counts = []
    for model, rows in buffers.items():
        if not rows:
            continue
        columns = [field.name for field in fields(model)]
        with INSERT_SECONDS.labels(TABLES[model]).time():
            client.insert(TABLES[model], rows, column_names=columns)
        ROWS_INSERTED.labels(TABLES[model]).inc(len(rows))
        counts.append(f"{len(rows)} {TABLES[model]}")
        rows.clear()
    try:
        consumer.commit(asynchronous=False)
    except KafkaException as error:
        logger.warning("commit failed, retrying at the next flush: %s", error)
    logger.info("inserted %s", ", ".join(counts))


def consume(
    consumer: Consumer,
    client: Client,
    models: dict[str, type[Record]],
    stopping: Event,
    batch_size: int,
    flush_seconds: float,
) -> None:
    buffers: dict[type[Record], list[tuple]] = {model: [] for model in TABLES}
    pending = 0
    next_flush = time.monotonic() + flush_seconds
    try:
        while not stopping.is_set():
            if pending >= batch_size or time.monotonic() >= next_flush:
                if pending:
                    flush(client, consumer, buffers)
                pending = 0
                next_flush = time.monotonic() + flush_seconds

            message = consumer.poll(0.1)
            if message is None:
                continue
            if message.error():
                logger.error("kafka error: %s", message.error())
                continue
            value = message.value()
            topic = message.topic()
            if value is None or topic is None:
                continue

            model = models[topic]
            try:
                row = to_row(model, value)
            except (ValueError, KeyError, TypeError) as error:
                MESSAGES_SKIPPED.labels(topic).inc()
                logger.error(
                    "skipping %s[%s]@%s: %r %r",
                    topic,
                    message.partition(),
                    message.offset(),
                    error,
                    value,
                )
                consumer.store_offsets(message)
                continue

            buffers[model].append(row)
            consumer.store_offsets(message)
            pending += 1
    finally:
        if pending:
            flush(client, consumer, buffers)


def main() -> None:
    stopping = stop_event()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    start_http_server(int(os.environ.get("METRICS_PORT", "8000")))
    batch_size = int(os.environ.get("SINK_BATCH_SIZE", "1000"))
    flush_seconds = float(os.environ.get("SINK_FLUSH_SECONDS", "1"))
    models: dict[str, type[Record]] = {
        os.environ.get("KAFKA_TOPIC_QUOTES", "md.quotes"): Quote,
        os.environ.get("KAFKA_TOPIC_TRADES", "md.trades"): Trade,
        "derived.bars.1m": Bar,
        "derived.spreads.1m": Spread,
        "derived.features.10s": Feature,
        "derived.signals.10s": Signal,
        "paper.fills": PaperFill,
    }

    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
        username=os.environ.get("CLICKHOUSE_USER", "tickplant"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "tickplant"),
        database=os.environ.get("CLICKHOUSE_DATABASE", "tickplant"),
    )
    consumer = Consumer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": os.environ.get("KAFKA_GROUP_ID", "clickhouse-sink"),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(list(models))

    for topic in models:
        MESSAGES_SKIPPED.labels(topic)
    for table in TABLES.values():
        ROWS_INSERTED.labels(table)
    try:
        consume(consumer, client, models, stopping, batch_size, flush_seconds)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
