"""Build signed quotes from the registered driver policy at the evaluation pin."""

from collections import defaultdict
from dataclasses import dataclass

from mz_workflows.sdk.app import App, Claim, Function, View, quotes
from mz_workflows.sdk.policy import integer


@dataclass
class Change:
    consumed: int = 0
    credited: int = 0

    def add(self, demand: Claim) -> None:
        if demand.kind == "credit":
            self.credited = integer(self.credited + demand.units)
        else:
            self.consumed = integer(self.consumed + demand.units)


def changes(app: App, fn: Function, raw: str) -> dict[str, Change]:
    """A transfer can only credit units debited within the same capacity."""
    assert fn.admission
    legs = defaultdict(Change)
    net = defaultdict(int)
    for demand in quotes(fn.admission, *fn.arguments(raw)):
        c = demand.resource
        if app.resources.get(c.prefix) is not c or (c.over is not None and not isinstance(c.over, View)):
            raise ValueError("expected a registered resource")
        if demand.kind not in ("consume", "credit") or (c.window_ms and demand.kind == "credit"):
            raise ValueError("expected consumption or a non-expiring credit")
        legs[demand.lane].add(demand)
        net[c.prefix] += -demand.units if demand.kind == "credit" else demand.units
    if not legs or any(total < 0 for total in net.values()):
        raise ValueError("empty allocation or unbacked credit")
    return dict(legs)
