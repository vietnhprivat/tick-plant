import datetime

import dagster as dg
import pyarrow as pa

from tickplant_orchestration.coinbase_rest import CoinbaseRest
from tickplant_orchestration.lake import lake_root, write_parquet
from tickplant_orchestration.resources import ClickHouseResource

INSTRUMENT_FIELDS = [
    "product_id",
    "product_type",
    "status",
    "base_currency_id",
    "quote_currency_id",
    "base_increment",
    "quote_increment",
    "price_increment",
    "base_min_size",
    "base_max_size",
    "quote_min_size",
    "quote_max_size",
    "trading_disabled",
    "is_disabled",
    "cancel_only",
    "limit_only",
    "post_only",
    "auction_mode",
    "view_only",
]


def to_instrument(product: dict) -> dict:
    instrument = {}
    for field in INSTRUMENT_FIELDS:
        instrument[field] = product[field]
    return instrument


@dg.asset(group_name="lake")
def instruments(clickhouse: ClickHouseResource) -> dg.MaterializeResult:
    query = """
    SELECT DISTINCT symbol FROM trades
    WHERE venue = 'coinbase' AND exchange_ts >= now() - INTERVAL 1 DAY
    ORDER BY symbol
    """
    rows = clickhouse.get_client().query(query).result_rows
    rest = CoinbaseRest()
    records = []
    for (symbol,) in rows:
        records.append(to_instrument(rest.product(symbol)))
    today = datetime.datetime.now(datetime.UTC).date().isoformat()
    directory = lake_root() / "instruments" / "venue=coinbase" / f"date={today}"
    path = write_parquet(pa.Table.from_pylist(records), directory)
    return dg.MaterializeResult(metadata={"instruments": len(records), "path": str(path)})
