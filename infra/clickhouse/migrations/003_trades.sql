CREATE TABLE IF NOT EXISTS tickplant.trades
(
    venue        LowCardinality(String),
    symbol       LowCardinality(String),
    trade_id     String,
    price        Decimal(18, 8),
    size         Decimal(18, 8),
    side         LowCardinality(String),
    exchange_ts  DateTime64(9, 'UTC'),
    recv_ts      DateTime64(9, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(exchange_ts)
ORDER BY (venue, symbol, exchange_ts, trade_id);
