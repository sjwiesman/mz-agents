"""Try the proposed surface using pure business functions and the existing provider quote contract."""

import pytest

from mz_workflows.sdk.policy import quotes
from tests.reference.allocation import Change, Ctx
from tests.reference.capacity_examples import (
    Order,
    Trade,
    Transfer,
    admit,
    buy,
    credit,
    fulfill,
    sell,
    stock,
    tokens,
    transfer,
)


def test_checkout_groups_duplicate_skus_and_requires_credit():
    result = fulfill(Ctx(), Order("A", "client", (("x", 2), ("y", 1), ("x", 3)), 90))
    assert result.value == "allocated" and result.otherwise == "review"
    assert {key: c.value(1) for key, c in result.allocation.changes.items()} == {
        stock.key("x"): (5, 5),
        stock.key("y"): (1, 1),
        credit.key("client"): (90, 90),
    }
    for invalid in [-5, 0, True]:
        with pytest.raises(ValueError):
            stock.consume("x", invalid)


def test_transfer_cannot_fund_itself():
    move = transfer(Transfer("M", "x", "x", 3))
    assert move.changes == {stock.key("x"): Change(3, 0, 0, 0)}


def test_price_changes_affect_booked_positions_only():
    held = admit(Ctx(), Trade("T", "X", 5, 10))
    booked = admit(Ctx(), Trade("T", "X", 5))
    assert held.allocation.key == booked.allocation.key
    assert held.allocation.changes[buy.key("X")].value(12) == (50, 50)
    assert sell.key("X") not in held.allocation.changes
    assert booked.allocation.changes[buy.key("X")].value(12) == (60, 60)
    assert booked.allocation.changes[sell.key("X")].value(12) == (0, -60)


def test_token_estimates_use_existing_provider_quotes():
    assert quotes("worker", "tenant", 60, calls=tokens) == {"provider": ("tokens", "tenant", 60)}
