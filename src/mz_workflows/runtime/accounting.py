"""Build signed quotes from the registered driver policy at the evaluation pin."""

from collections import defaultdict
from dataclasses import dataclass

from mz_workflows.sdk.app import App, Demand, Function, View
from mz_workflows.sdk.policy import integer


@dataclass
class Change:
    consumed: int = 0
    credited: int = 0

    def add(self, demand: Demand) -> None:
        if demand.credit:
            self.credited = integer(self.credited + demand.units)
        else:
            self.consumed = integer(self.consumed + demand.units)

    def quote(self, supply: int, price: int, pending: bool) -> tuple[int, int | None, int, int]:
        """Check gross demand even when this transfer credits the same lane."""
        if pending:
            return 0, supply if self.consumed else None, self.consumed * price, price
        ceiling = supply - self.credited * price if self.consumed else None
        return self.consumed - self.credited, ceiling, 0, price


def changes(app: App, fn: Function, raw: str) -> dict[tuple[str, str], Change]:
    """A transfer can only credit units debited within the same capacity."""
    assert fn.allocation
    legs = defaultdict(Change)
    net = defaultdict(int)
    for demand in fn.allocation(*fn.arguments(raw)):
        if not isinstance(demand, Demand):
            raise ValueError("expected a capacity demand")
        c = demand.capacity
        if app.capacities.get(c.prefix) is not c or not isinstance(c.over, View):
            raise ValueError("expected a registered view capacity")
        legs[c.prefix, demand.key].add(demand)
        net[c.prefix] += -demand.units if demand.credit else demand.units
    if not legs or any(total < 0 for total in net.values()):
        raise ValueError("empty allocation or unbacked credit")
    return dict(legs)
