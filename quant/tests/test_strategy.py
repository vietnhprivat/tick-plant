from decimal import Decimal

import pytest
from tickplant_quant.strategy import position_direction, target_quantity


@pytest.mark.parametrize(
    ("quantity", "direction"),
    [(Decimal("0.00002156"), 1), (Decimal(0), 0), (Decimal("-0.00002156"), -1)],
)
def test_position_direction_is_the_sign_of_the_net_position(
    quantity: Decimal, direction: int
) -> None:
    assert position_direction(quantity) == direction


def test_target_quantity_rounds_up_to_size_increment() -> None:
    quantity = target_quantity(
        Decimal(1), Decimal("46389.365"), Decimal("0.00000001"), Decimal("0.00000001")
    )
    assert quantity == Decimal("0.00002156")
    assert quantity * Decimal("46389.365") >= 1


def test_target_quantity_falls_back_to_minimum_size() -> None:
    quantity = target_quantity(Decimal(1), Decimal("1412.63"), Decimal("0.0001"), Decimal("0.01"))
    assert quantity == Decimal("0.01")
