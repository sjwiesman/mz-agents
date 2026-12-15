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

    def quote(self, supply: int, price: int, pending: bool) -> tuple[int, int | None, int, int]:
        """Check gross demand even when this transfer credits the same lane."""
        if pending:
            return 0, supply if self.consumed else None, self.consumed * price, price
        ceiling = supply - self.credited * price if self.consumed else None
        return self.consumed - self.credited, ceiling, 0, price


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
        sql.SQL("SELECT k,price,supply FROM capacity_balances WHERE k IN ({}) AND supply IS NOT NULL").format(
            sql.SQL(",").join(sql.Placeholder() for _ in legs)
        ),
        tuple(legs),
    )
    balances = {k: (int(price), int(supply)) for k, price, supply in await rows.fetchall()}
    missing = sorted(legs.keys() - balances.keys())
    if missing:
        reads = [*root.reads, (len(root.reads), "@$limit", missing[0], None, False)]
        return Proof(root.fn, root.args, None, reads=reads)

    [(identity, body)] = proposal.writes.items()
    binding = json.loads(body)
    fallback = {k: binding[k] for k in ("owner", "workflow", "key")}
    denial = json.dumps({**fallback, "encoded": root.otherwise})
    holds = {}
    writes = {}
    guards = set(proposal.reads)
    for k, leg in legs.items():
        price, supply = balances[k]
        writes["quota", k] = json.dumps(leg.quote(supply, price, pending=root.pending is not None))
        if root.pending is not None:
            # The resolution removes the fixed hold in both cases. Only
            # acceptance installs the live contribution, including credits.
            holds[k] = [leg.consumed - leg.credited, leg.consumed * price]
        guards.add(("limit", k))
    if holds:
        binding["changes"] = holds
    writes[identity] = json.dumps(binding, separators=(",", ":"))
    return replace(proposal, writes=writes, reads=frozenset(guards), on_short={identity: denial})
