from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expression import Expression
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
    .add_columns(((col("bid_value") + col("ask_value")) / 2).alias("mid"))
    .select(
        col("venue"),
        col("symbol"),
        col("event_time"),
        col("mid"),
        ((col("ask_value") - col("bid_value")) / col("mid") * 10000).alias("spread_bps"),
        (
            (col("bid_size_value") - col("ask_size_value"))
            / (col("bid_size_value") + col("ask_size_value"))
        ).alias("size_imbalance"),
        null_of(DOUBLE).alias("price"),
        null_of(DOUBLE).alias("size"),
        null_of(DOUBLE).alias("signed_size"),
    )
)

trades = (
    table_environment.from_path("trades")
    .select(
        col("venue"),
        col("symbol"),
        col("event_time"),
        col("taker_side"),
        col("price").cast(DOUBLE).alias("price_value"),
        col("size").cast(DOUBLE).alias("size_value"),
    )
    .select(
        col("venue"),
        col("symbol"),
        col("event_time"),
        null_of(DOUBLE).alias("mid"),
        null_of(DOUBLE).alias("spread_bps"),
        null_of(DOUBLE).alias("size_imbalance"),
        col("price_value").alias("price"),
        col("size_value").alias("size"),
        if_then_else(col("taker_side") == "buy", col("size_value"), -col("size_value")).alias(
            "signed_size"
        ),
    )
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
)


def symbol_window(preceding: Expression, alias: str) -> OverWindow:
    return (
        Over.partition_by(col("venue"), col("symbol"))
        .order_by(col("window_time"))
        .preceding(preceding)
        .alias(alias)
    )


features = (
    windows.over_window(symbol_window(lit(10).seconds, "last_10s"))
    .select(col("*"), col("mid").first_value.over(col("last_10s")).alias("mid_10s_ago"))
    .over_window(symbol_window(lit(1).minutes, "last_1m"))
    .select(
        col("*"),
        col("mid").first_value.over(col("last_1m")).alias("mid_1m_ago"),
        col("mid").avg.over(col("last_1m")).alias("mean_mid_1m"),
        (col("mid") * col("mid")).avg.over(col("last_1m")).alias("mean_squared_mid_1m"),
    )
    .over_window(symbol_window(lit(5).minutes, "last_5m"))
    .select(col("*"), col("mid").first_value.over(col("last_5m")).alias("mid_5m_ago"))
    .add_columns(
        (col("mean_squared_mid_1m") - col("mean_mid_1m") * col("mean_mid_1m")).alias("variance_1m")
    )
    .select(
        col("venue"),
        col("symbol"),
        call_sql("UNIX_TIMESTAMP(CAST(window_begin AS STRING)) * 1000000000").alias("window_start"),
        col("mid"),
        (col("mid") / col("mid_10s_ago") - 1).alias("return_10s"),
        (col("mid") / col("mid_1m_ago") - 1).alias("return_1m"),
        (col("mid") / col("mid_5m_ago") - 1).alias("return_5m"),
        if_then_else(col("variance_1m") > 0, col("variance_1m").sqrt / col("mid"), lit(0.0)).alias(
            "volatility_1m"
        ),
        col("spread_bps"),
        col("size_imbalance"),
        col("quote_count"),
        col("trade_count"),
        col("volume").if_null(0.0).alias("volume"),
        if_then_else(col("trade_count") > 0, col("signed_volume") / col("volume"), lit(0.0)).alias(
            "trade_imbalance"
        ),
        if_then_else(
            col("trade_count") > 0,
            col("last_price") * col("volume") / col("notional") - 1,
            lit(0.0),
        ).alias("vwap_distance"),
    )
)

features.execute_insert("features")
