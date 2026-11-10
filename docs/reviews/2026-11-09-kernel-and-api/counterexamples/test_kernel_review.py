"""Scratch counterexample tests T1 to T5 for the kernel review, as run for it. The maintained versions, with assertions, are in tests/sim/test_counterexamples.py."""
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


@action("wh.ship", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def ship(args: Shipment, idempotency_key: str) -> None: ...


@action("wh.recall", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def recall(args: Recall, idempotency_key: str) -> None: ...


# T1: flip-flop
flip = Workflow("flip")
decisions = flip.view("k.decisions", key="order_id", columns=("ship",))


@flip.step
async def decide(ctx: Ctx, inp: dict) -> dict:
    d = ctx.read(decisions, ctx.key)
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        await ctx.confirmed(ctx.act(ship, Shipment(order_id=ctx.key)))
    except EffectError as e:
        return {"shipped": False, "error": type(e).__name__}
    return {"shipped": True}


@flip.revisit(decide)
async def undo(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall, Recall(order_id=e.args.order_id))


# T2: finished case from a relation, then the row retracts
fin = Workflow("fin")
fin.cases("k.fin_cases", key="order_id", columns=("sku",))


@fin.step
async def fulfil(ctx: Ctx, row: dict) -> str:
    await ctx.confirmed(ctx.act(ship, Shipment(order_id=ctx.key)))
    ctx.finish()
    return "shipped"


@fin.revisit(fulfil)
async def undo_fin(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        ctx.act(recall, Recall(order_id=e.args.order_id))


# T3: a deadline is forgotten when an intermediate run does not reach the sleep
dl = Workflow("dl")
flags = dl.view("k.flags", key="id", columns=("n",))


@dl.step
async def waiter(ctx: Ctx, inp: dict) -> str:
    f = ctx.read(flags, ctx.key)
    if f is not None and f.n > 0:
        await ctx.model(f"question {f.n}")
    await ctx.sleep(timedelta(hours=10), name="deadline")
    return "woke"


# T4: a cold chain of data-dependent reads longer than 3 * max_rounds
chain_wf = Workflow("chain")
chain = chain_wf.view("k.chain", key="id", columns=("nxt",))


@chain_wf.step
async def walk(ctx: Ctx, inp: dict) -> str:
    k = "0"
    for _ in range(30):
        row = ctx.read(chain, k)
        k = row.nxt
    return k


# T5: a child keyed too coarsely answers for an input the parent no longer passes
echo = Workflow("echo")


@echo.step
async def say(ctx: Ctx, inp: dict) -> dict:
    ctx.finish()
    return inp


parent = Workflow("parent", children=[echo])
pin = parent.view("k.pin", key="id", columns=("v",))


@parent.step
async def ask(ctx: Ctx, inp: dict) -> dict:
    v = ctx.read(pin, ctx.key).v
    got = await ctx.child(echo, ctx.key, {"v": v})
    return {"passed": v, "got": got["v"]}


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(flip, fin, dl, chain_wf, echo, parent, actions=[ship, recall]) as sim:
        sim.model.on(str, "answer")
        yield sim


def applied(sim: Simulation, a: object, order_id: str) -> int:
    return len([1 for args, k, ok in sim.action(a).log if args.order_id == order_id and ok])


def test_t1_recompensated_effect_is_resurrected(sim: Simulation) -> None:
    sim.table(decisions).insert({"order_id": "o1", "ship": True})
    sim.start(flip, "o1", {})
    sim.settle()
    assert applied(sim, ship, "o1") == 1
    sim.table(decisions).update("o1", ship=False)
    sim.settle()
    assert applied(sim, recall, "o1") == 1
    sim.table(decisions).update("o1", ship=True)
    sim.settle()
    print("T1 output:", sim.output(flip, "o1", "decide"), "ships:", applied(sim, ship, "o1"),
          "recalls:", applied(sim, recall, "o1"))
    print("T1 ship effects:", sim.effects(ship), "recall effects:", sim.effects(recall))
    print("T1 orphans:", sim._query("SELECT action, key, state FROM orphans"))
    print("T1 cases:", sim._query("SELECT workflow, case_id FROM cases ORDER BY 1, 2"))


def test_t2_finished_case_row_retracts(sim: Simulation) -> None:
    sim.cases(fin).insert({"order_id": "f1", "sku": "x"})
    sim.settle()
    print("T2 result:", sim.result(fin, "f1"), "ships:", applied(sim, ship, "f1"))
    sim.cases(fin).delete("f1")
    sim.settle()
    print("T2 after row delete: recalls:", applied(sim, recall, "f1"))


def test_t3_deadline_forgotten(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "d1", "n": 0})
    sim.start(dl, "d1", {})
    sim.settle()
    q = ("SELECT r.version, r.status, i.fire_at::text FROM runs r LEFT JOIN intents i ON i.run_id = r.run_id "
         "AND i.key LIKE 'after:%%' WHERE r.workflow = 'dl' ORDER BY r.version")
    before = sim._query(q)
    sim.table(flags).update("d1", n=1)
    sim.settle()
    after = sim._query(q)
    print("T3 before:", before)
    print("T3 after:", after)


def test_t5_child_input_mismatch(sim: Simulation) -> None:
    sim.table(pin).insert({"id": "p1", "v": 1})
    sim.start(parent, "p1", {})
    sim.settle()
    print("T5 first:", sim.output(parent, "p1", "ask"))
    sim.table(pin).update("p1", v=2)
    sim.settle()
    print("T5 second:", sim.output(parent, "p1", "ask"))


def test_t4_cold_chain(sim: Simulation) -> None:
    for i in range(31):
        sim.table(chain).insert({"id": str(i), "nxt": str(i + 1)})
    sim.start(chain_wf, "c1", {})
    try:
        sim.settle(timedelta(seconds=25))
    except Exception as e:  # noqa: BLE001
        print("T4 settle raised:", type(e).__name__, str(e)[:200])
    print("T4 runs:", sim._query("SELECT version, status, error FROM runs WHERE workflow = 'chain'"))
    print("T4 output:", sim.output(chain_wf, "c1", "walk"))
