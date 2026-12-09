import signal
from threading import Event

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer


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
