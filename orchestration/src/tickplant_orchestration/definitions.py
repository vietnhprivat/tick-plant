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

lake_retry_policy = dg.RetryPolicy(max_retries=3, delay=600)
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
    op_retry_policy=lake_retry_policy,
)
lake_rebuild = dg.define_asset_job(
    "lake_rebuild",
    selection=[lake_trades, lake_bars],
    op_retry_policy=lake_retry_policy,
)
instruments_daily = dg.define_asset_job("instruments_daily", selection=[instruments])


@dg.sensor(job=lake_rebuild, default_status=dg.DefaultSensorStatus.RUNNING)
def backfilled_days(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    records = context.instance.fetch_materializations(
        trades_backfill.key, limit=100, cursor=context.cursor, ascending=True
    )
    exported = context.instance.get_materialized_partitions(lake_trades.key)
    run_requests = []
    for record in records.records:
        materialization = record.asset_materialization
        if materialization is None:
            continue
        days = materialization.metadata.get("days_inserted")
        if not isinstance(days, dg.JsonMetadataValue) or days.data is None:
            continue
        for day in days.data:
            if day == materialization.partition or day not in exported:
                continue
            run_requests.append(
                dg.RunRequest(run_key=f"{record.storage_id}/{day}", partition_key=day)
            )
    return dg.SensorResult(run_requests=run_requests, cursor=records.cursor)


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
    jobs=[lake_daily, lake_rebuild, instruments_daily],
    sensors=[backfilled_days],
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
