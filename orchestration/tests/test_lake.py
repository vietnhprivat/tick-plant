import dagster as dg
from tickplant_orchestration.lake import MINIMUM_WINDOWS, window_count_check


def exports(*windows: int) -> dict[str, dict[str, int | str]]:
    written = {}
    for index, rows in enumerate(windows):
        written[f"coinbase/SYMBOL-{index}"] = {"rows": rows, "path": ""}
    return written


def test_window_count_warns_only_below_ninety_five_percent_of_a_day() -> None:
    assert window_count_check(exports(8640, MINIMUM_WINDOWS)).passed

    result = window_count_check(exports(8640, MINIMUM_WINDOWS - 1))

    assert not result.passed
    assert result.severity == dg.AssetCheckSeverity.WARN
    assert result.metadata["coinbase/SYMBOL-1"] == dg.MetadataValue.int(MINIMUM_WINDOWS - 1)


def test_window_count_fails_without_any_symbol() -> None:
    assert not window_count_check({}).passed
