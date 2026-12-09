CREATE TABLE IF NOT EXISTS tickplant.features_10s
(
    venue            LowCardinality(String),
    symbol           LowCardinality(String),
    window_start     DateTime64(9, 'UTC'),
    mid              Float64,
    return_10s       Nullable(Float64),
    return_1m        Nullable(Float64),
    return_5m        Nullable(Float64),
    volatility_1m    Nullable(Float64),
    spread_bps       Float64,
    size_imbalance   Float64,
    quote_count      UInt32,
    trade_count      UInt32,
    volume           Float64,
    trade_imbalance  Float64,
    vwap_distance    Float64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (venue, symbol, window_start);
