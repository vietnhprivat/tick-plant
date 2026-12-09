import os

import dagster as dg

from tickplant_orchestration.backfill import no_trade_gaps, trades_backfill
from tickplant_orchestration.instruments import instruments
from tickplant_orchestration.lake import (
    lake_bars,
    lake_features,
    lake_quotes,
    lake_spreads,
    lake_trades,
)
from tickplant_orchestration.model import ridge_model
from tickplant_orchestration.resources import ClickHouseResource

lake_daily = dg.define_asset_job(
    "lake_daily",
    selection=[
        trades_backfill,
        lake_trades,
        lake_quotes,
        lake_bars,
        lake_spreads,
        lake_features,
        ridge_model,
    ],
)
instruments_daily = dg.define_asset_job("instruments_daily", selection=[instruments])

defs = dg.Definitions(
    assets=[
        trades_backfill,
        lake_trades,
        lake_quotes,
        lake_bars,
        lake_spreads,
        lake_features,
        ridge_model,
        instruments,
    ],
    asset_checks=[no_trade_gaps],
    jobs=[lake_daily, instruments_daily],
    schedules=[
        dg.build_schedule_from_partitioned_job(
            lake_daily,
            hour_of_day=0,
            minute_of_hour=10,
            default_status=dg.DefaultScheduleStatus.RUNNING,
        ),
        dg.ScheduleDefinition(
            job=instruments_daily,
            cron_schedule="5 0 * * *",
            default_status=dg.DefaultScheduleStatus.RUNNING,
        ),
    ],
    resources={
        "clickhouse": ClickHouseResource(
            host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
            port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
            user=os.environ.get("CLICKHOUSE_USER", "tickplant"),
            password=os.environ.get("CLICKHOUSE_PASSWORD", "tickplant"),
        )
    },
)
