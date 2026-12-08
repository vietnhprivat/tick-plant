from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import call, call_sql, col, lit
from pyflink.table.window import Tumble

PRICE = DataTypes.DECIMAL(18, 8)

table_environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
config = table_environment.get_config()
config.set("pipeline.name", "spreads_1m")
config.set("table.local-time-zone", "UTC")
config.set("table.exec.source.idle-timeout", "10 s")

table_environment.execute_sql("""
    CREATE TABLE quotes (
        venue STRING,
        symbol STRING,
        bid STRING,
        ask STRING,
        exchange_ts BIGINT,
        event_time AS TO_TIMESTAMP_LTZ(exchange_ts / 1000000, 3),
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'md.quotes',
        'properties.bootstrap.servers' = 'kafka:19092',
        'properties.group.id' = 'flink-spreads-1m',
        'scan.startup.mode' = 'group-offsets',
        'properties.auto.offset.reset' = 'earliest',
        'format' = 'json'
    )
""")

table_environment.execute_sql("""
    CREATE TABLE spreads (
        venue STRING,
        symbol STRING,
        window_start BIGINT,
        mean_spread STRING,
        min_spread STRING,
        max_spread STRING,
        mean_spread_bps DOUBLE,
        last_bid STRING,
        last_ask STRING,
        quote_count BIGINT
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'derived.spreads.1m',
        'properties.bootstrap.servers' = 'kafka:19092',
        'key.format' = 'raw',
        'key.fields' = 'symbol',
        'value.format' = 'json',
        'sink.delivery-guarantee' = 'at-least-once'
    )
""")

quotes = (
    table_environment.from_path("quotes")
    .add_columns(
        col("bid").cast(PRICE).alias("bid_value"),
        col("ask").cast(PRICE).alias("ask_value"),
    )
    .add_columns((col("ask_value") - col("bid_value")).alias("spread"))
    .add_columns(
        (
            col("spread").cast(DataTypes.DOUBLE())
            / ((col("ask_value") + col("bid_value")).cast(DataTypes.DOUBLE()) / 2)
            * 10000
        ).alias("spread_bps")
    )
)

spreads = (
    quotes.window(Tumble.over(lit(1).minutes).on(col("event_time")).alias("minute"))
    .group_by(col("venue"), col("symbol"), col("minute"))
    .select(
        col("venue"),
        col("symbol"),
        col("minute").start.alias("minute_start"),
        col("spread").avg.alias("mean_spread"),
        col("spread").min.alias("min_spread"),
        col("spread").max.alias("max_spread"),
        col("spread_bps").avg.alias("mean_spread_bps"),
        call("LAST_VALUE", col("bid_value")).alias("last_bid"),
        call("LAST_VALUE", col("ask_value")).alias("last_ask"),
        col("bid").count.alias("quote_count"),
    )
    .select(
        col("venue"),
        col("symbol"),
        call_sql("UNIX_TIMESTAMP(CAST(minute_start AS STRING)) * 1000000000").alias("window_start"),
        col("mean_spread").cast(PRICE).cast(DataTypes.STRING()),
        col("min_spread").cast(DataTypes.STRING()),
        col("max_spread").cast(DataTypes.STRING()),
        col("mean_spread_bps"),
        col("last_bid").cast(DataTypes.STRING()),
        col("last_ask").cast(DataTypes.STRING()),
        col("quote_count"),
    )
)

spreads.execute_insert("spreads")
