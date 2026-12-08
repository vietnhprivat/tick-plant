CREATE TABLE IF NOT EXISTS tickplant.spreads_1m
(
    venue            LowCardinality(String),
    symbol           LowCardinality(String),
    window_start     DateTime64(9, 'UTC'),
    mean_spread      Decimal(18, 8),
    min_spread       Decimal(18, 8),
    max_spread       Decimal(18, 8),
    mean_spread_bps  Float64,
    last_bid         Decimal(18, 8),
    last_ask         Decimal(18, 8),
    quote_count      UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (venue, symbol, window_start);
