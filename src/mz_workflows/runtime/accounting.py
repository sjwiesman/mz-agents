"""Build signed quotes from the registered driver policy at the evaluation pin."""

import json
from collections import defaultdict
from dataclasses import dataclass, replace

from psycopg import AsyncConnection, sql

from mz_workflows.runtime.evidence import FinalProof, Proof
from mz_workflows.runtime.prefix import Proposal
from mz_workflows.sdk.app import App, Demand, Function, Marked, View
from mz_workflows.sdk.policy import integer


@dataclass
class Change:
    required: int = 0
    required_quantity: int = 0
    fixed: int = 0
    quantity: int = 0

    def add(self, demand: Demand) -> None:
        amount = demand.units
        sign = -1 if demand.credit else 1
        if isinstance(amount, Marked):
            self.quantity += sign * amount.quantity
            if not demand.credit:
                self.required_quantity = integer(self.required_quantity + amount.quantity)
        else:
            self.fixed += sign * amount
            if not demand.credit:
                self.required = integer(self.required + amount)

    def quote(self, price: int, ceiling: int, pending: bool) -> tuple[int, int | None]:
        # The admission test uses gross costs. A pending review defers all
        # credits and freezes its gross charge at the original price.
        need = self.required + price * self.required_quantity
        debit = need if pending else self.fixed + price * self.quantity
        return debit, ceiling - need + debit if need else None


def changes(app: App, fn: Function, raw: str) -> dict[str, Change]:
    """A transfer can only credit units debited within the same capacity and unit type."""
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
        amount = demand.units
        units = amount.quantity if isinstance(amount, Marked) else amount
        net[c.prefix, isinstance(amount, Marked)] += -units if demand.credit else units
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
            "SELECT k,price,total + available FROM capacity_balances WHERE k IN ({}) AND supply IS NOT NULL"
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
    binding["changes"] = {}
    writes = {}
    guards = set(proposal.reads)
    for k, leg in legs.items():
        debit, ceiling = leg.quote(*balances[k], pending=root.approval is not None)
        writes["quota", k] = json.dumps([debit, ceiling])
        binding["changes"][k] = [leg.fixed, leg.quantity, debit]
        guards.update({("limit", k), ("revision", k)})
    writes[identity] = json.dumps(binding, separators=(",", ":"))
    return replace(proposal, writes=writes, reads=frozenset(guards))
