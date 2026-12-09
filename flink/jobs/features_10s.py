from pyflink.table import DataTypes, EnvironmentSettings, Table, TableEnvironment
from pyflink.table.expressions import call_sql, col, if_then_else, lit, null_of
from pyflink.table.window import Over, OverWindow, Tumble

DOUBLE = DataTypes.DOUBLE()

table_environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
config = table_environment.get_config()
config.set("pipeline.name", "features_10s")
config.set("table.local-time-zone", "UTC")
config.set("table.exec.source.idle-timeout", "10 s")

table_environment.execute_sql("""
    CREATE TABLE quotes (
        venue STRING,
        symbol STRING,
        bid STRING,
        ask STRING,
        bid_size STRING,
        ask_size STRING,
        exchange_ts BIGINT,
        event_time AS TO_TIMESTAMP_LTZ(exchange_ts / 1000000, 3),
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'md.quotes',
        'properties.bootstrap.servers' = 'kafka:19092',
        'properties.group.id' = 'flink-features-10s',
        'scan.startup.mode' = 'group-offsets',
        'properties.auto.offset.reset' = 'earliest',
        'format' = 'json'
    )
""")

table_environment.execute_sql("""
    CREATE TABLE trades (
        venue STRING,
        symbol STRING,
        price STRING,
        size STRING,
        taker_side STRING,
        exchange_ts BIGINT,
        event_time AS TO_TIMESTAMP_LTZ(exchange_ts / 1000000, 3),
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'md.trades',
        'properties.bootstrap.servers' = 'kafka:19092',
        'properties.group.id' = 'flink-features-10s',
        'scan.startup.mode' = 'group-offsets',
        'properties.auto.offset.reset' = 'earliest',
        'format' = 'json'
    )
""")

table_environment.execute_sql("""
    CREATE TABLE features (
        venue STRING,
        symbol STRING,
        window_start BIGINT,
        mid DOUBLE,
        return_10s DOUBLE,
        return_1m DOUBLE,
        return_5m DOUBLE,
        volatility_1m DOUBLE,
        spread_bps DOUBLE,
        size_imbalance DOUBLE,
        quote_count BIGINT,
        trade_count BIGINT,
        volume DOUBLE,
        trade_imbalance DOUBLE,
        vwap_distance DOUBLE
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'derived.features.10s',
        'properties.bootstrap.servers' = 'kafka:19092',
        'key.format' = 'raw',
        'key.fields' = 'symbol',
        'value.format' = 'json',
        'sink.delivery-guarantee' = 'at-least-once'
    )
""")

quotes = (
    table_environment.from_path("quotes")
    .select(
        col("venue"),
        col("symbol"),
        col("event_time"),
        col("bid").cast(DOUBLE).alias("bid_value"),
        col("ask").cast(DOUBLE).alias("ask_value"),
        col("bid_size").cast(DOUBLE).alias("bid_size_value"),
        col("ask_size").cast(DOUBLE).alias("ask_size_value"),
    )
    .where(
        (col("bid_value") > 0)
        & (col("ask_value") > 0)
        & (col("bid_size_value") + col("ask_size_value") > 0)
    )
    .select(
        col("venue"),
        col("symbol"),
        col("event_time"),
        ((col("bid_value") + col("ask_value")) / 2).alias("mid"),
        (
            (col("ask_value") - col("bid_value")) / (col("ask_value") + col("bid_value")) * 20000
        ).alias("spread_bps"),
        (
            (col("bid_size_value") - col("ask_size_value"))
            / (col("bid_size_value") + col("ask_size_value"))
        ).alias("size_imbalance"),
        null_of(DOUBLE).alias("price"),
        null_of(DOUBLE).alias("size"),
        null_of(DOUBLE).alias("signed_size"),
    )
)

trades = table_environment.from_path("trades").select(
    col("venue"),
    col("symbol"),
    col("event_time"),
    null_of(DOUBLE).alias("mid"),
    null_of(DOUBLE).alias("spread_bps"),
    null_of(DOUBLE).alias("size_imbalance"),
    col("price").cast(DOUBLE).alias("price"),
    col("size").cast(DOUBLE).alias("size"),
    if_then_else(
        col("taker_side") == "buy", col("size").cast(DOUBLE), -col("size").cast(DOUBLE)
    ).alias("signed_size"),
)

windows = (
    quotes.union_all(trades)
    .window(Tumble.over(lit(10).seconds).on(col("event_time")).alias("ten_seconds"))
    .group_by(col("venue"), col("symbol"), col("ten_seconds"))
    .select(
        col("venue"),
        col("symbol"),
        col("ten_seconds").start.alias("window_begin"),
        col("ten_seconds").rowtime.alias("window_time"),
        col("mid").last_value.alias("mid"),
        col("spread_bps").avg.alias("spread_bps"),
        col("size_imbalance").avg.alias("size_imbalance"),
        col("mid").count.alias("quote_count"),
        col("price").count.alias("trade_count"),
        col("size").sum.alias("volume"),
        col("signed_size").sum.alias("signed_volume"),
        (col("price") * col("size")).sum.alias("notional"),
        col("price").last_value.alias("last_price"),
    )
    .where(col("quote_count") > 0)
    .add_columns(
        call_sql("UNIX_TIMESTAMP(CAST(window_begin AS STRING)) * 1000000000").alias("window_start")
    )
)


def lookback(seconds: int) -> OverWindow:
    return (
        Over.partition_by(col("venue"), col("symbol"))
        .order_by(col("window_time"))
        .preceding(lit(seconds).seconds)
        .alias("lookback")
    )


def add_return(table: Table, seconds: int, name: str) -> Table:
    lag = lit(seconds * 1_000_000_000, DataTypes.BIGINT(nullable=False))
    return (
        table.over_window(lookback(seconds))
        .select(
            col("*"),
            col("mid").first_value.over(col("lookback")).alias("previous_mid"),
            col("window_start").first_value.over(col("lookback")).alias("previous_start"),
        )
        .add_columns(
            if_then_else(
                col("previous_start") == col("window_start") - lag,
                col("mid") / col("previous_mid") - 1,
                null_of(DOUBLE),
            ).alias(name)
        )
        .drop_columns(col("previous_mid"), col("previous_start"))
    )


features = add_return(windows, 10, "return_10s")
features = (
    features.over_window(lookback(50))
    .select(
        col("*"),
        col("return_10s").count.over(col("lookback")).alias("return_count"),
        col("return_10s").avg.over(col("lookback")).alias("mean_return"),
        (col("return_10s") * col("return_10s"))
        .avg.over(col("lookback"))
        .alias("mean_squared_return"),
    )
    .add_columns(
        (col("mean_squared_return") - col("mean_return") * col("mean_return")).alias("variance")
    )
    .add_columns(
        if_then_else(
            col("return_count") == 6,
            if_then_else(col("variance") > 0, col("variance").sqrt, lit(0.0)),
            null_of(DOUBLE),
        ).alias("volatility_1m")
    )
)
features = add_return(features, 60, "return_1m")
features = add_return(features, 300, "return_5m")

features.select(
    col("venue"),
    col("symbol"),
    col("window_start"),
    col("mid"),
    col("return_10s"),
    col("return_1m"),
    col("return_5m"),
    col("volatility_1m"),
    col("spread_bps"),
    col("size_imbalance"),
    col("quote_count"),
    col("trade_count"),
    col("volume").if_null(0.0).alias("volume"),
    if_then_else(col("volume") > 0, col("signed_volume") / col("volume"), lit(0.0)).alias(
        "trade_imbalance"
    ),
    if_then_else(
        col("volume") > 0, col("last_price") * col("volume") / col("notional") - 1, lit(0.0)
    ).alias("vwap_distance"),
).execute_insert("features")
