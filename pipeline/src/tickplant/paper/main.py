import json
import logging
import os
import time
from collections import deque
from dataclasses import asdict, dataclass, field

from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Gauge, start_http_server

from tickplant.kafka import commit, raise_on_error, read_values, stop_event
from tickplant.models import PaperFill, Signal, Trade, from_json
from tickplant.timing import (
    DEFAULT_THRESHOLD,
    SECOND_NS,
    fill_after,
    is_late,
    target_direction,
)

logger = logging.getLogger(__name__)

STRATEGY = "threshold"
TRADE_BUFFER_NS = 15 * 60 * SECOND_NS

FILLS = Counter("tickplant_paper_fills_total", "Paper fills", ["strategy", "signal", "symbol"])
POSITION = Gauge(
    "tickplant_paper_position", "Position in base units", ["strategy", "signal", "symbol"]
)
SIGNALS_SKIPPED = Counter(
    "tickplant_paper_signals_skipped_total", "Signals not traded on", ["reason"]
)


@dataclass(slots=True)
class Book:
    position: float = 0.0
    last_window_start: int = 0
    queue: deque[Signal] = field(default_factory=deque)
    trades: deque[Trade] = field(default_factory=deque)


def direction_of(position: float) -> int:
    if position > 0:
        return 1
    if position < 0:
        return -1
    return 0


def restore_books(fills: list[PaperFill], signal_name: str) -> dict[str, Book]:
    """Rebuild position and last traded window per symbol from every fill of this strategy.

    Signals still queued at a crash are lost once their offsets are committed; the next signal
    re-targets the position.
    """
    books: dict[str, Book] = {}
    for fill in fills:
        if fill.strategy != STRATEGY or fill.signal != signal_name:
            continue
        books[fill.symbol] = Book(
            position=fill.position_after, last_window_start=fill.signal_window_start
        )
    return books


class PaperTrader:
    def __init__(self, signal_name: str, threshold: float, books: dict[str, Book]) -> None:
        self.signal_name = signal_name
        self.threshold = threshold
        self.books = books

    def fill_time(self, signal: Signal) -> int:
        return fill_after(signal.window_start, signal.emitted_ts)

    def on_signal(self, signal: Signal) -> list[PaperFill]:
        if signal.signal != self.signal_name:
            return []
        book = self.books.setdefault(signal.symbol, Book())
        if signal.window_start <= book.last_window_start:
            SIGNALS_SKIPPED.labels("replayed").inc()
            return []
        book.last_window_start = signal.window_start
        if is_late(signal.window_start, signal.emitted_ts):
            SIGNALS_SKIPPED.labels("late").inc()
            logger.debug("%s signal at %d is late", signal.symbol, signal.window_start)
            return []
        book.queue.append(signal)
        if len(book.queue) > 1:
            return []

        fill_time = self.fill_time(signal)
        for trade in book.trades:
            if trade.exchange_ts >= fill_time:
                return self.execute_ready(book, trade)
        return []

    def on_trade(self, trade: Trade) -> list[PaperFill]:
        if float(trade.price) <= 0:
            return []
        book = self.books.setdefault(trade.symbol, Book())
        book.trades.append(trade)
        while book.trades[0].exchange_ts < trade.exchange_ts - TRADE_BUFFER_NS:
            book.trades.popleft()
        return self.execute_ready(book, trade)

    def execute_ready(self, book: Book, trade: Trade) -> list[PaperFill]:
        """Trade towards the latest signal ready at this trade; earlier ready ones are moot."""
        signal = None
        while book.queue and self.fill_time(book.queue[0]) <= trade.exchange_ts:
            if signal is not None:
                SIGNALS_SKIPPED.labels("superseded").inc()
            signal = book.queue.popleft()
        if signal is None:
            return []
        fill_time = self.fill_time(signal)
        if book.trades[-1].exchange_ts - fill_time > TRADE_BUFFER_NS:
            SIGNALS_SKIPPED.labels("stale").inc()
            logger.debug("%s signal at %d is stale", signal.symbol, signal.window_start)
            return []
        if trade is book.trades[0] and trade.exchange_ts > fill_time:
            logger.warning(
                "%s trades at %d are not buffered, filling at %d",
                signal.symbol,
                fill_time,
                trade.exchange_ts,
            )
        fill = self.execute(book, signal, trade)
        if fill is None:
            return []
        return [fill]

    def execute(self, book: Book, signal: Signal, trade: Trade) -> PaperFill | None:
        direction = target_direction(signal.predicted_return, self.threshold)
        if direction == direction_of(book.position):
            return None
        price = float(trade.price)
        position_after = direction / price
        quantity = position_after - book.position
        book.position = position_after
        return PaperFill(
            venue=trade.venue,
            symbol=trade.symbol,
            strategy=STRATEGY,
            signal=signal.signal,
            fill_ts=trade.exchange_ts,
            trade_id=trade.trade_id,
            side="buy" if quantity > 0 else "sell",
            quantity=abs(quantity),
            price=price,
            notional=abs(quantity) * price,
            position_after=position_after,
            signal_window_start=signal.window_start,
        )


def main() -> None:
    stopping = stop_event()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    start_http_server(int(os.environ.get("METRICS_PORT", "8000")))
    for reason in ["replayed", "late", "superseded", "stale", "unparseable"]:
        SIGNALS_SKIPPED.labels(reason)
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    group_id = os.environ.get("KAFKA_GROUP_ID", "paper-trader")
    signals_topic = os.environ.get("KAFKA_TOPIC_SIGNALS", "derived.signals.10s")
    trades_topic = os.environ.get("KAFKA_TOPIC_TRADES", "md.trades")
    fills_topic = os.environ.get("KAFKA_TOPIC_FILLS", "paper.fills")
    signal_name = os.environ.get("PAPER_SIGNAL", "ridge_1m")
    threshold = float(os.environ.get("PAPER_THRESHOLD") or DEFAULT_THRESHOLD)
    symbols = os.environ.get("SYMBOLS", "BTC-USD,ETH-USD").split(",")
    for symbol in symbols:
        FILLS.labels(STRATEGY, signal_name, symbol)
        POSITION.labels(STRATEGY, signal_name, symbol)

    fills = []
    for value in read_values(bootstrap_servers, group_id, fills_topic):
        fills.append(from_json(PaperFill, value))
    books = restore_books(fills, signal_name)
    for symbol, book in books.items():
        POSITION.labels(STRATEGY, signal_name, symbol).set(book.position)
        logger.info("%s resuming at position %.8f", symbol, book.position)
    trader = PaperTrader(signal_name, threshold, books)

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([signals_topic, trades_topic])
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
        }
    )

    consumed = 0
    next_commit = time.monotonic() + 1
    try:
        while not stopping.is_set():
            if time.monotonic() >= next_commit:
                if consumed:
                    commit(producer, consumer)
                consumed = 0
                next_commit = time.monotonic() + 1

            message = consumer.poll(0.1)
            if message is None:
                continue
            if message.error():
                logger.error("kafka error: %s", message.error())
                continue
            value = message.value()
            if value is None:
                continue
            consumed += 1

            topic = message.topic()
            try:
                if topic == signals_topic:
                    new_fills = trader.on_signal(from_json(Signal, value))
                else:
                    new_fills = trader.on_trade(from_json(Trade, value))
            except (ValueError, KeyError, TypeError) as error:
                if topic == signals_topic:
                    SIGNALS_SKIPPED.labels("unparseable").inc()
                logger.error("skipping %s@%s: %r %r", topic, message.offset(), error, value)
                continue

            for fill in new_fills:
                logger.info(
                    "%s %s %.8f at %.2f, position %.8f",
                    fill.symbol,
                    fill.side,
                    fill.quantity,
                    fill.price,
                    fill.position_after,
                )
                producer.produce(
                    fills_topic,
                    key=f"{fill.symbol}|{fill.strategy}|{fill.signal}",
                    value=json.dumps(asdict(fill)),
                    timestamp=fill.fill_ts // 1_000_000,
                    on_delivery=raise_on_error,
                )
                FILLS.labels(fill.strategy, fill.signal, fill.symbol).inc()
                POSITION.labels(fill.strategy, fill.signal, fill.symbol).set(fill.position_after)
            producer.poll(0)
        if consumed:
            commit(producer, consumer)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
