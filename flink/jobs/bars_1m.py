from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import call, call_sql, col, if_then_else, lit
from pyflink.table.window import Tumble

PRICE = DataTypes.DECIMAL(18, 8)

table_environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
config = table_environment.get_config()
config.set("pipeline.name", "bars_1m")
config.set("table.local-time-zone", "UTC")
config.set("table.exec.source.idle-timeout", "10 s")

table_environment.execute_sql("""
    CREATE TABLE trades (
        venue STRING,
        symbol STRING,
        trade_id STRING,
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
        'properties.group.id' = 'flink-bars-1m',
        'scan.startup.mode' = 'group-offsets',
        'properties.auto.offset.reset' = 'earliest',
        'format' = 'json'
    )
""")

table_environment.execute_sql("""
    CREATE TABLE bars (
        venue STRING,
        symbol STRING,
        window_start BIGINT,
        `open` STRING,
        high STRING,
        low STRING,
        `close` STRING,
        volume STRING,
        buy_volume STRING,
        sell_volume STRING,
        vwap STRING,
        trade_count BIGINT
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'derived.bars.1m',
        'properties.bootstrap.servers' = 'kafka:19092',
        'key.format' = 'raw',
        'key.fields' = 'symbol',
        'value.format' = 'json',
        'sink.delivery-guarantee' = 'at-least-once'
    )
""")

trades = table_environment.from_path("trades").add_columns(
    col("price").cast(PRICE).alias("price_value"),
    col("size").cast(PRICE).alias("size_value"),
)
zero = lit(0).cast(PRICE)

bars = (
    trades.window(Tumble.over(lit(1).minutes).on(col("event_time")).alias("minute"))
    .group_by(col("venue"), col("symbol"), col("minute"))
    .select(
        col("venue"),
        col("symbol"),
        col("minute").start.alias("minute_start"),
        call("FIRST_VALUE", col("price_value")).alias("open"),
        col("price_value").max.alias("high"),
        col("price_value").min.alias("low"),
        call("LAST_VALUE", col("price_value")).alias("close"),
        col("size_value").sum.alias("volume"),
        if_then_else(col("taker_side") == "buy", col("size_value"), zero).sum.alias("buy_volume"),
        if_then_else(col("taker_side") == "sell", col("size_value"), zero).sum.alias("sell_volume"),
        (col("price_value") * col("size_value")).sum.alias("notional"),
        col("trade_id").count.alias("trade_count"),
    )
    .select(
        col("venue"),
        col("symbol"),
        call_sql("UNIX_TIMESTAMP(CAST(minute_start AS STRING)) * 1000000000").alias("window_start"),
        col("open").cast(DataTypes.STRING()),
        col("high").cast(DataTypes.STRING()),
        col("low").cast(DataTypes.STRING()),
        col("close").cast(DataTypes.STRING()),
        col("volume").cast(DataTypes.STRING()),
        col("buy_volume").cast(DataTypes.STRING()),
        col("sell_volume").cast(DataTypes.STRING()),
        (col("notional") / col("volume")).cast(PRICE).cast(DataTypes.STRING()).alias("vwap"),
        col("trade_count"),
    )
)

bars.execute_insert("bars")
