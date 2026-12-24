"""The answer keys and scorers of the agent evaluations, without a database or a model."""

import pytest

from examples.agents.disruption import world as supply
from examples.agents.disruption.cases import CASES
from examples.agents.disruption.rules import arrange as arrange_supply
from examples.agents.trip import world as travel
from examples.agents.trip.cases import TRIPS
from examples.agents.trip.rules import arrange as arrange_trip


@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_disruptions_can_be_solved(case):
    supply.check(case)
    by_rules = supply.score(case, arrange_supply(case))
    assert by_rules.best > 0 and by_rules.good <= by_rules.best


@pytest.mark.parametrize("trip", TRIPS.values(), ids=TRIPS)
def test_trips_can_be_solved(trip):
    assert travel.best(trip) == len(trip.travellers)
    by_rules = travel.score(trip, arrange_trip(trip))
    assert by_rules.good <= by_rules.best and by_rules.cents <= trip.budget_cents


def test_mistakes_count():
    case = CASES["D1"]
    wrong = supply.score(case, supply.Arranged({"alternative": 400}, {"O1": "alternative"}))
    assert wrong.wrong == ("O1",) and wrong.good == 0
    with pytest.raises(ValueError, match="more from original"):
        supply.score(case, supply.Arranged({"original": 100}, {"O1": "original"}))
    # Tia is a child and cannot fly without her father.
    assert travel.failures(TRIPS["T1"], {"Tia": "F3", "Ben": "F4"}) == ("Ben", "Tia")


def test_stock_on_request_needs_the_right_question(monkeypatch):
    monkeypatch.setattr(supply, "EMAILS", {})
    with pytest.raises(supply.EffectFailed):
        supply.order_desk("H2", "alternative", 300)
    supply.EMAILS["H2"] = ["Can you flash firmware 2.0 first?"]
    assert "300" in supply.order_desk("H2", "alternative", 300)
