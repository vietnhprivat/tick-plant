from decimal import Decimal

import pytest
from tickplant_quant.strategy import target_direction, target_quantity


@pytest.mark.parametrize(
    ("predicted_return", "direction"),
    [(0.0011, 1), (0.001, 0), (0.0, 0), (-0.001, 0), (-0.0011, -1)],
)
def test_target_direction_goes_long_or_short_beyond_threshold(
    predicted_return: float, direction: int
) -> None:
    assert target_direction(predicted_return, 0.001) == direction


def test_target_quantity_rounds_up_to_size_increment() -> None:
    quantity = target_quantity(
        Decimal(1), Decimal("46389.365"), Decimal("0.00000001"), Decimal("0.00000001")
    )
    assert quantity == Decimal("0.00002156")
    assert quantity * Decimal("46389.365") >= 1


def test_target_quantity_falls_back_to_minimum_size() -> None:
    quantity = target_quantity(Decimal(1), Decimal("1412.63"), Decimal("0.0001"), Decimal("0.01"))
    assert quantity == Decimal("0.01")
