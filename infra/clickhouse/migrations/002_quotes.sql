CREATE TABLE IF NOT EXISTS tickplant.quotes
(
    venue        LowCardinality(String),
    symbol       LowCardinality(String),
    bid          Decimal(18, 8),
    ask          Decimal(18, 8),
    bid_size     Decimal(18, 8),
    ask_size     Decimal(18, 8),
    exchange_ts  DateTime64(9, 'UTC'),
    recv_ts      DateTime64(9, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(exchange_ts)
PRIMARY KEY (venue, symbol, exchange_ts)
ORDER BY (venue, symbol, exchange_ts, bid, ask, bid_size, ask_size);
