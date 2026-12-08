CREATE TABLE IF NOT EXISTS tickplant.bars_1m
(
    venue         LowCardinality(String),
    symbol        LowCardinality(String),
    window_start  DateTime64(9, 'UTC'),
    open          Decimal(18, 8),
    high          Decimal(18, 8),
    low           Decimal(18, 8),
    close         Decimal(18, 8),
    volume        Decimal(18, 8),
    buy_volume    Decimal(18, 8),
    sell_volume   Decimal(18, 8),
    vwap          Decimal(18, 8),
    trade_count   UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (venue, symbol, window_start);
