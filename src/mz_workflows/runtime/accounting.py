"""Build signed quotes from the registered driver policy at the evaluation pin."""

import json
from collections import defaultdict
from dataclasses import dataclass, replace

from psycopg import AsyncConnection, sql

from mz_workflows.runtime.evidence import FinalProof, Proof
from mz_workflows.runtime.prefix import Proposal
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

    def quote(self, ceiling: int, pending: bool) -> tuple[int, int | None]:
        # Apply credits only after testing gross consumption. Subtracting
        # them from both sides of the comparison keeps the test exact.
        credit = 0 if pending else self.credited
        return self.consumed - credit, ceiling - credit if self.consumed else None


def changes(app: App, fn: Function, raw: str) -> dict[str, Change]:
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
        legs[c.prefix + demand.key].add(demand)
        net[c.prefix] += -demand.units if demand.credit else demand.units
    if not legs or any(total < 0 for total in net.values()):
        raise ValueError("empty allocation or unbacked credit")
    return dict(legs)


async def allocate(
    db: AsyncConnection, app: App, fn: Function, root: FinalProof, proposal: Proposal
) -> Proposal | Proof:
    """A missing limit records a graph suspension. A known shortage is a terminal alternative."""
    assert root.otherwise is not None
    legs = changes(app, fn, root.args)
    rows = await db.execute(
        sql.SQL(
            "SELECT k,price,unit_ceiling FROM capacity_balances WHERE k IN ({}) AND unit_ceiling IS NOT NULL"
        ).format(sql.SQL(",").join(sql.Placeholder() for _ in legs)),
        tuple(legs),
    )
    balances = {k: (int(price), int(ceiling)) for k, price, ceiling in await rows.fetchall()}
    missing = sorted(legs.keys() - balances.keys())
    if missing:
        reads = [*root.reads, (len(root.reads), "@$limit", missing[0], None, False)]
        return Proof(root.fn, root.args, None, reads=reads)

    [(identity, body)] = proposal.writes.items()
    binding = json.loads(body)
    fallback = {k: binding[k] for k in ("owner", "workflow", "key")}
    binding["denial"] = json.dumps({**fallback, "encoded": root.otherwise})
    holds = {}
    writes = {}
    guards = set(proposal.reads)
    for k, leg in legs.items():
        price, ceiling = balances[k]
        writes["quota", k] = json.dumps(leg.quote(ceiling, pending=root.pending is not None))
        if root.pending is not None:
            # Only pending decisions need a price snapshot. Include credit-only keys
            # so resolution invalidates all quotes affected by conversion.
            holds[k] = [leg.consumed, leg.credited, price]
        guards.update({("limit", k), ("revision", k)})
    if holds:
        binding["changes"] = holds
    writes[identity] = json.dumps(binding, separators=(",", ":"))
    return replace(proposal, writes=writes, reads=frozenset(guards))
