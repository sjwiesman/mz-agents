"""Build signed quotes from the registered driver policy at the evaluation pin."""

from collections import defaultdict

from mz_workflows.sdk.app import App, Demand, Function, View
from mz_workflows.sdk.policy import integer


def changes(app: App, fn: Function, raw: str) -> tuple[Demand, ...]:
    """Reject invalid callback output before it can enter a closed timestamp.

    Preflight bigint bounds and report policy errors to the application. DDIR
    consumes every term, including repeated legs, and checks backing per ticket.
    """
    assert fn.allocation
    bounds = defaultdict(int)
    net = defaultdict(int)
    terms = tuple(fn.allocation(*fn.arguments(raw)))
    for demand in terms:
        if not isinstance(demand, Demand):
            raise ValueError("expected a capacity demand")
        c = demand.capacity
        if app.capacities.get(c.prefix) is not c or not isinstance(c.over, View):
            raise ValueError("expected a registered view capacity")
        k = c.prefix, demand.key, demand.credit
        bounds[k] = integer(bounds[k] + demand.units)
        net[c.prefix] += -demand.units if demand.credit else demand.units
    if not terms or any(total < 0 for total in net.values()):
        raise ValueError("empty allocation or unbacked credit")
    return terms
