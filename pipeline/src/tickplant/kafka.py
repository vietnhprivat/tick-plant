import signal
from threading import Event

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition


def stop_event() -> Event:
    stopping = Event()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signal_number, lambda number, frame: stopping.set())
    return stopping


def raise_on_error(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        raise KafkaException(error)


def commit(producer: Producer, consumer: Consumer) -> None:
    undelivered = producer.flush(10)
    if undelivered:
        raise RuntimeError(f"{undelivered} messages still undelivered, not committing")
    consumer.commit(asynchronous=False)


def read_values(
    bootstrap_servers: str, group_id: str, topic: str, lookback: int | None = None
) -> list[bytes]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    values = []
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        assignments = []
        end_offsets = {}
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high == low:
                continue
            start = low if lookback is None else max(low, high - lookback)
            assignments.append(TopicPartition(topic, partition, start))
            end_offsets[partition] = high
        consumer.assign(assignments)
        while end_offsets:
            message = consumer.poll(10)
            if message is None:
                raise RuntimeError(f"timed out reading {topic}")
            partition = message.partition()
            offset = message.offset()
            value = message.value()
            if message.error() is not None or offset is None or value is None:
                continue
            if partition not in end_offsets:
                continue
            if offset + 1 >= end_offsets[partition]:
                del end_offsets[partition]
            values.append(value)
    finally:
        consumer.close()
    return values
