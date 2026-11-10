"""Scratch counterexample tests T6 and T7 for the kernel review, as run for it. The maintained versions, with assertions, are in tests/sim/test_counterexamples.py."""
from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectError, Idempotent, Revisit, Workflow, action
from mz_agents.testing import Simulation


class Shipment(BaseModel):
    order_id: str


class Recall(BaseModel):
    order_id: str


class Pay(BaseModel):
    order_id: str
    amount: int


@action("wh.ship", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def ship(args: Shipment, idempotency_key: str) -> None: ...


@action("wh.recall", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def recall(args: Recall, idempotency_key: str) -> None: ...


@action("pay.out", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def pay(args: Pay, idempotency_key: str) -> None: ...


@action("pay.reverse", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def unpay(args: Pay, idempotency_key: str) -> None: ...


# T6: a parent that suspends before re-reaching ctx.child cancels a finished child
kid = Workflow("kid")


@kid.step
async def work(ctx: Ctx, inp: dict) -> str:
    await ctx.confirmed(ctx.act(ship, Shipment(order_id=ctx.key)))
    ctx.finish()
    return "ok"


@kid.revisit(work)
async def undo_kid(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        ctx.act(recall, Recall(order_id=e.args.order_id))


par = Workflow("par", children=[kid])
flags = par.view("k2.flags", key="id", columns=("n",))


@par.step
async def lead(ctx: Ctx, inp: dict) -> str:
    f = ctx.read(flags, ctx.key)
    if f is not None and f.n > 0:
        await ctx.approval("go", show={"n": f.n})
    return await ctx.child(kid, ctx.key, {})


# T7: a re-decided amount can only be compensated, never replaced
amt = Workflow("amt")
amounts = amt.view("k2.amounts", key="id", columns=("amount",))


@amt.step
async def settle(ctx: Ctx, inp: dict) -> dict:
    a = ctx.read(amounts, ctx.key).amount
    try:
        await ctx.confirmed(ctx.act(pay, Pay(order_id=ctx.key, amount=a)))
    except EffectError as e:
        return {"paid": None, "error": type(e).__name__}
    return {"paid": a}


@amt.revisit(settle)
async def undo_amt(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        ctx.act(unpay, Pay(order_id=e.args.order_id, amount=e.args.amount))


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(kid, par, amt, actions=[ship, recall, pay, unpay]) as sim:
        yield sim


def n_ok(sim: Simulation, a: object, order_id: str) -> list:
    return [args for args, k, ok in sim.action(a).log if args.order_id == order_id and ok]


def test_t6_parent_suspends_before_child(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "p1", "n": 0})
    sim.start(par, "p1", {})
    sim.settle()
    print("T6 start: parent output", sim.output(par, "p1", "lead"), "ships", len(n_ok(sim, ship, "p1")),
          "recalls", len(n_ok(sim, recall, "p1")))
    sim.table(flags).update("p1", n=1)
    sim.settle()
    print("T6 parent pending on approval: recalls", len(n_ok(sim, recall, "p1")),
          "cases", sim._query("SELECT workflow, case_id FROM cases ORDER BY 1, 2"))
    (req,) = sim.approvals()
    sim.respond(req, "approved")
    sim.settle()
    print("T6 after approval: parent output", sim.output(par, "p1", "lead"), "ships", len(n_ok(sim, ship, "p1")),
          "recalls", len(n_ok(sim, recall, "p1")))


def test_t7_replacement_dead_end(sim: Simulation) -> None:
    sim.table(amounts).insert({"id": "a1", "amount": 300})
    sim.start(amt, "a1", {})
    sim.settle()
    print("T7 first:", sim.output(amt, "a1", "settle"), "pays", n_ok(sim, pay, "a1"))
    sim.table(amounts).update("a1", amount=250)
    sim.settle()
    print("T7 second:", sim.output(amt, "a1", "settle"), "pays", n_ok(sim, pay, "a1"), "reversals",
          n_ok(sim, unpay, "a1"))
    print("T7 effects:", sim.effects(pay))
