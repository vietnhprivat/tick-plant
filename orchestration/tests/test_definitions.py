import dagster as dg
from tickplant_orchestration.definitions import backfilled_days

partitions = dg.DailyPartitionsDefinition(start_date="2026-12-01")


def backfill_attempt(days_inserted: list[str], fails: bool) -> dg.AssetsDefinition:
    @dg.asset(name="trades_backfill", partitions_def=partitions)
    def trades_backfill(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        observation = dg.AssetObservation(
            asset_key=context.asset_key,
            partition=context.partition_key,
            metadata={"days_inserted": days_inserted},
        )
        context.log_event(observation)
        if fails:
            raise dg.Failure("Coinbase REST gave up", allow_retries=False)
        return dg.MaterializeResult()

    return trades_backfill


def export(instance: dg.DagsterInstance, day: str) -> None:
    instance.report_runless_asset_event(dg.AssetMaterialization("lake_trades", partition=day))


def evaluate(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    result = backfilled_days(context)
    assert isinstance(result, dg.SensorResult)
    return result


def test_sensor_rebuilds_exported_days_including_those_from_failed_attempts() -> None:
    instance = dg.DagsterInstance.ephemeral()
    for day in ["2026-12-03", "2026-12-04", "2026-12-05"]:
        export(instance, day)
    succeeded = backfill_attempt(["2026-12-04", "2026-12-05", "2026-12-06"], fails=False)
    assert dg.materialize([succeeded], partition_key="2026-12-05", instance=instance).success
    failed = backfill_attempt(["2026-12-03"], fails=True)
    result = dg.materialize(
        [failed], partition_key="2026-12-07", instance=instance, raise_on_error=False
    )
    assert not result.success

    sensor_result = evaluate(dg.build_sensor_context(instance=instance))

    partition_keys = []
    run_keys = []
    for request in sensor_result.run_requests or []:
        partition_keys.append(request.partition_key)
        run_keys.append(request.run_key)
    assert partition_keys == ["2026-12-04", "2026-12-05", "2026-12-03"]
    assert len(set(run_keys)) == len(run_keys)
    context = dg.build_sensor_context(instance=instance, cursor=sensor_result.cursor)
    assert evaluate(context).run_requests == []
