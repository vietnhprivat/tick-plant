import json
import logging
from collections import deque
from threading import Event
from typing import cast

import pytest
from clickhouse_connect.driver.client import Client
from confluent_kafka import Consumer, KafkaError, KafkaException
from tickplant.models import Feature, Record, Trade
from tickplant.sinks.clickhouse import TABLES, consume, to_row

TRADE = {
    "venue": "coinbase",
    "symbol": "BTC-USD",
    "trade_id": "1",
    "price": "47588.66",
    "size": "0.1",
    "taker_side": "buy",
    "exchange_ts": 10,
    "recv_ts": 20,
}


def test_to_row_ignores_extra_fields_and_rejects_missing_ones() -> None:
    with_extra_field = {**TRADE, "new_field": "x"}
    assert to_row(Trade, json.dumps(with_extra_field).encode()) == tuple(TRADE.values())

    without_price = dict(TRADE)
    del without_price["price"]
    with pytest.raises(KeyError):
        to_row(Trade, json.dumps(without_price).encode())


def test_to_row_maps_flink_feature_message() -> None:
    message = (
        b'{"venue":"coinbase","symbol":"ETH-USD","window_start":1796779040000000000,'
        b'"mid":1428.96,"return_10s":-1.119570085086341E-4,"return_1m":3.640334910812726E-4,'
        b'"return_5m":8.895488516413863E-4,"volatility_1m":1.4273022393063547E-4,'
        b'"spread_bps":0.5693591751424828,"size_imbalance":0.07136732479677012,'
        b'"quote_count":44,"trade_count":14,"volume":5.68133644,'
        b'"trade_imbalance":-0.9915842512576142,"vwap_distance":1.0362221068982436E-5}'
    )

    row = to_row(Feature, message)

    assert TABLES[Feature] == "features_10s"
    assert row[:4] == ("coinbase", "ETH-USD", 1796779040000000000, 1428.96)
    assert row[10:12] == (44, 14)
    assert row[-1] == 1.0362221068982436e-5


def test_to_row_keeps_null_feature_history() -> None:
    message = (
        b'{"venue":"coinbase","symbol":"BTC-USD","window_start":1796748260000000000,'
        b'"mid":46383.525,"return_10s":null,"return_1m":null,"return_5m":null,'
        b'"volatility_1m":null,"spread_bps":0.0021556860020852144,'
        b'"size_imbalance":0.10623525987337647,"quote_count":47,"trade_count":0,'
        b'"volume":0.0,"trade_imbalance":0.0,"vwap_distance":0.0}'
    )

    row = to_row(Feature, message)

    assert row[4:8] == (None, None, None, None)
    assert row[8] == 0.0021556860020852144


class FakeMessage:
    def __init__(self, partition: int, offset: int) -> None:
        self.partition_number = partition
        self.offset_number = offset

    def error(self) -> None:
        return None

    def topic(self) -> str:
        return "md.trades"

    def partition(self) -> int:
        return self.partition_number

    def offset(self) -> int:
        return self.offset_number

    def value(self) -> bytes:
        return json.dumps({**TRADE, "trade_id": str(self.offset_number)}).encode()


class InterruptedMessage(FakeMessage):
    def value(self) -> bytes:
        raise KeyboardInterrupt


class UnparseableMessage(FakeMessage):
    def value(self) -> bytes:
        return b"not json"


class FakeConsumer:
    def __init__(self, messages: list[FakeMessage], stopping: Event, stop_at: int) -> None:
        self.messages = deque(messages)
        self.stopping = stopping
        self.stop_at = stop_at
        self.stored: dict[int, int] = {}
        self.committed: dict[int, int] = {}
        self.failing_commits = 0

    def poll(self, timeout: float) -> FakeMessage | None:
        if not self.messages:
            return None
        message = self.messages.popleft()
        if message.offset() == self.stop_at:
            self.stopping.set()
        return message

    def store_offsets(self, message: FakeMessage) -> None:
        self.stored[message.partition()] = message.offset() + 1

    def commit(self, asynchronous: bool) -> None:
        if self.failing_commits:
            self.failing_commits -= 1
            raise KafkaException(KafkaError(KafkaError.REBALANCE_IN_PROGRESS))
        self.committed.update(self.stored)


class FakeClient:
    def __init__(self) -> None:
        self.trade_ids: list[str] = []

    def insert(self, table: str, rows: list[tuple], column_names: list[str]) -> None:
        for row in rows:
            self.trade_ids.append(row[2])


class FailingClient(FakeClient):
    def insert(self, table: str, rows: list[tuple], column_names: list[str]) -> None:
        raise RuntimeError("clickhouse is down")


def run_sink(consumer: FakeConsumer, client: FakeClient) -> None:
    models: dict[str, type[Record]] = {"md.trades": Trade}
    consume(cast(Consumer, consumer), cast(Client, client), models, consumer.stopping, 2, 60)


def test_stop_after_poll_inserts_and_commits_the_polled_message() -> None:
    messages = []
    for offset in range(5):
        messages.append(FakeMessage(offset % 2, offset))
    consumer = FakeConsumer(messages, Event(), stop_at=2)
    client = FakeClient()

    run_sink(consumer, client)

    assert client.trade_ids == ["0", "1", "2"]
    assert consumer.committed == {0: 3, 1: 2}
    assert len(consumer.messages) == 2


def test_interrupt_after_poll_never_commits_past_the_unbuffered_message() -> None:
    messages = [FakeMessage(0, 0), FakeMessage(0, 1), FakeMessage(0, 2), InterruptedMessage(0, 3)]
    consumer = FakeConsumer(messages, Event(), stop_at=-1)
    client = FakeClient()

    with pytest.raises(KeyboardInterrupt):
        run_sink(consumer, client)

    assert client.trade_ids == ["0", "1", "2"]
    assert consumer.committed == {0: 3}


def test_failed_insert_propagates_without_committing() -> None:
    consumer = FakeConsumer([FakeMessage(0, 0), FakeMessage(0, 1)], Event(), stop_at=1)

    with pytest.raises(RuntimeError):
        run_sink(consumer, FailingClient())

    assert consumer.committed == {}


def test_unparseable_message_is_skipped_and_its_offset_committed() -> None:
    messages = [FakeMessage(0, 0), UnparseableMessage(1, 0), FakeMessage(0, 1)]
    consumer = FakeConsumer(messages, Event(), stop_at=1)
    client = FakeClient()

    run_sink(consumer, client)

    assert client.trade_ids == ["0", "1"]
    assert consumer.committed == {0: 2, 1: 1}


def test_failed_commit_is_logged_and_retried_at_the_next_flush(
    caplog: pytest.LogCaptureFixture,
) -> None:
    messages = []
    for offset in range(5):
        messages.append(FakeMessage(0, offset))
    consumer = FakeConsumer(messages, Event(), stop_at=4)
    consumer.failing_commits = 1
    client = FakeClient()

    with caplog.at_level(logging.WARNING):
        run_sink(consumer, client)

    assert client.trade_ids == ["0", "1", "2", "3", "4"]
    assert consumer.committed == {0: 5}
    assert "commit failed, retrying at the next flush" in caplog.text
