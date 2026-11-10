"""The kernel review's counterexamples T1 to T7.

Each test asserts the behavior the kernel should have. One the kernel does not
have yet is marked `xfail(strict=True)` with the task that fixes it. The review
describes each one (`docs/reviews/2026-11-09-kernel-and-api/kernel-review.md`).

One Simulation serves the module, and each test uses its own workflows and case
IDs. T4 leaves its case busy, so it runs last and cancels its case.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Action, Ctx, EffectError, EffectUndoneError, Idempotent, Revisit, Workflow, action
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

IDEMPOTENT = Idempotent(ttl=timedelta(hours=1))


class Shipment(BaseModel):
    order_id: str


class Pay(BaseModel):
    order_id: str
    amount: int


@action("wh.ship", key=("order_id",), idempotency=IDEMPOTENT)
def ship(args: Shipment, idempotency_key: str) -> None: ...


@action("wh.recall", key=("order_id",), idempotency=IDEMPOTENT)
def recall(args: Shipment, idempotency_key: str) -> None: ...


@action("pay.out", key=("order_id",), idempotency=IDEMPOTENT)
def pay(args: Pay, idempotency_key: str) -> None: ...


@action("pay.reverse", key=("order_id",), idempotency=IDEMPOTENT)
def unpay(args: Pay, idempotency_key: str) -> None: ...


async def recall_all(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        ctx.act(recall, Shipment(order_id=e.args.order_id), compensates=e.effect_id)


# T1: a decision flips to ship, away, and back.
flip = Workflow("flip")
decisions = flip.view("k.decisions", key="order_id", columns=("ship",))


@flip.step
async def decide(ctx: Ctx, inp: dict) -> dict:
    d = ctx.read(decisions, ctx.key)
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        try:
            await ctx.act(ship, Shipment(order_id=ctx.key))
        except EffectUndoneError as e:
            await ctx.act(ship, Shipment(order_id=ctx.key), reissue=e)
    except EffectError as e:
        return {"shipped": False, "error": type(e).__name__}
    return {"shipped": True}


flip.revisit(decide)(recall_all)


# T2: a case from a relation finishes, then its row is deleted.
fin = Workflow("fin")
fin.cases("k.fin_cases", key="order_id", columns=("sku",))


@fin.step
async def fulfil(ctx: Ctx, row: dict) -> str:
    await ctx.act(ship, Shipment(order_id=ctx.key))
    ctx.finish()
    return "shipped"


fin.revisit(fulfil)(recall_all)


# T3: a run that suspends before reaching a sleep, between two that reach it.
dl = Workflow("dl")
dl_flags = dl.view("k.dl_flags", key="id", columns=("n",))


@dl.step
async def waiter(ctx: Ctx, inp: dict) -> str:
    f = ctx.read(dl_flags, ctx.key)
    if f is not None and f.n > 0:
        await ctx.model(f"question {f.n}")
    await ctx.sleep(timedelta(hours=10), name="deadline")
    return "woke"


# T4: a cold chain of data-dependent reads longer than 3 transactions of 8 rounds.
chain_wf = Workflow("chain")
chain = chain_wf.view("k.chain", key="id", columns=("nxt",))


@chain_wf.step
async def walk(ctx: Ctx, inp: dict) -> str:
    k = "0"
    for _ in range(30):
        k = ctx.read(chain, k).nxt
    return k


# T5: a parent passes a child new input after the child finished.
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


# T6: a parent re-runs and suspends on an approval before it reaches ctx.child.
kid = Workflow("kid")


@kid.step
async def work(ctx: Ctx, inp: dict) -> str:
    await ctx.act(ship, Shipment(order_id=ctx.key))
    ctx.finish()
    return "ok"


kid.revisit(work)(recall_all)

par = Workflow("par", children=[kid])
par_flags = par.view("k.par_flags", key="id", columns=("n",))


@par.step
async def lead(ctx: Ctx, inp: dict) -> str:
    f = ctx.read(par_flags, ctx.key)
    if f is not None and f.n > 0:
        await ctx.approval("go", show={"n": f.n})
    return await ctx.child(kid, ctx.key, {})


# T7: an amount is paid, then re-decided.
amt = Workflow("amt")
amounts = amt.view("k.amounts", key="id", columns=("amount",))


@amt.step
async def settle(ctx: Ctx, inp: dict) -> dict:
    a = ctx.read(amounts, ctx.key).amount
    try:
        await ctx.act(pay, Pay(order_id=ctx.key, amount=a))
    except EffectError as e:
        return {"paid": None, "error": type(e).__name__}
    return {"paid": a}


@amt.revisit(settle)
async def reverse(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        ctx.act(unpay, Pay(order_id=e.args.order_id, amount=e.args.amount), compensates=e.effect_id)


# A shipment whose recall fails for good.
und = Workflow("und")
und_flags = und.view("k.und", key="id", columns=("ship",))


@und.step
async def und_decide(ctx: Ctx, inp: dict) -> bool:
    if ctx.read(und_flags, ctx.key).ship:
        await ctx.act(ship, Shipment(order_id=ctx.key))
    return True


und.revisit(und_decide)(recall_all)


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(flip, fin, dl, chain_wf, echo, parent, kid, par, amt, und,
                    actions=[ship, recall, pay, unpay]) as sim:
        sim.model.on(str, "answer")
        yield sim


def applied(sim: Simulation, a: Action, order_id: str) -> list:
    """The args of every call of `a` for `order_id` that succeeded."""
    return [args for args, _, ok in sim.action(a).log if args.order_id == order_id and ok]


def test_t1_redeclared_after_recall(sim: Simulation) -> None:
    """Ship, recall, ship again: the second ship happens, or the step learns that
    the first was undone."""
    sim.table(decisions).insert({"order_id": "o1", "ship": True})
    sim.start(flip, "o1", {})
    sim.settle()
    sim.table(decisions).update("o1", ship=False)
    sim.settle()
    assert len(applied(sim, recall, "o1")) == 1
    sim.table(decisions).update("o1", ship=True)
    sim.settle()
    out = sim.output(flip, "o1", "decide")
    assert len(applied(sim, ship, "o1")) == 2 or out.get("error") == "EffectUndoneError", out


def test_t2_row_delete_after_finish(sim: Simulation) -> None:
    """A finished case keeps its effects when its source row goes away."""
    sim.cases(fin).insert({"order_id": "f1", "sku": "x"})
    sim.settle()
    assert sim.result(fin, "f1").status == "done"
    sim.cases(fin).delete("f1")
    sim.settle()
    assert applied(sim, recall, "f1") == []


def test_t3_deadline_fixed(sim: Simulation) -> None:
    """Every run that reads a sleep's timer reads the same deadline, even when a
    run in between suspended before reaching the sleep."""
    sim.table(dl_flags).insert({"id": "d1", "n": 0})
    sim.start(dl, "d1", {})
    sim.settle()
    sim.table(dl_flags).update("d1", n=1)
    sim.settle()
    rows = sim._query("SELECT r.version, i.fire_at::text FROM runs r "
                      "JOIN intents i ON i.run_id = r.run_id AND i.kind = 'read' AND i.key LIKE 'after:%%' "
                      "WHERE r.workflow = 'dl' AND r.case_id = 'd1' ORDER BY r.version")
    assert len(rows) >= 2
    assert len({fire_at for _, fire_at in rows}) == 1, rows


def test_t5_child_input_mismatch(sim: Simulation) -> None:
    """A parent that passes a finished child different input fails, rather than
    receiving the result for the old input."""
    sim.table(pin).insert({"id": "p1", "v": 1})
    sim.start(parent, "p1", {})
    sim.settle()
    assert sim.output(parent, "p1", "ask") == {"passed": 1, "got": 1}
    sim.table(pin).update("p1", v=2)
    sim.settle()
    ((status, error),) = sim._query("SELECT status, error FROM latest WHERE workflow = 'parent' AND case_id = 'p1'")
    assert status == "failed" and "ChildInputMismatchError" in (error or ""), (status, error)


def test_t6_suspended_parent_holds_child(sim: Simulation) -> None:
    """A parent re-run that suspends before reaching ctx.child keeps the child, and
    its shipment."""
    sim.table(par_flags).insert({"id": "p6", "n": 0})
    sim.start(par, "p6", {})
    sim.settle()
    assert len(applied(sim, ship, "p6")) == 1
    sim.table(par_flags).update("p6", n=1)
    sim.settle()
    assert applied(sim, recall, "p6") == []
    (req,) = sim.approvals()
    sim.respond(req, "approved")
    sim.settle()
    assert (len(applied(sim, ship, "p6")), applied(sim, recall, "p6")) == (1, [])


def test_t7_redecided_amount_replaced(sim: Simulation) -> None:
    """A paid amount that is re-decided is reversed and the new amount paid."""
    sim.table(amounts).insert({"id": "a7", "amount": 300})
    sim.start(amt, "a7", {})
    sim.settle()
    sim.table(amounts).update("a7", amount=250)
    sim.settle()
    assert [p.amount for p in applied(sim, pay, "a7")] == [300, 250]
    assert [p.amount for p in applied(sim, unpay, "a7")] == [300]


def test_failed_undo_keeps_original(sim: Simulation) -> None:
    """A compensation that fails for good leaves the original confirmed, holding
    its key, and lists the compensation for an operator. Nothing retries it."""
    sim.table(und_flags).insert({"id": "u1", "ship": True})
    sim.start(und, "u1")
    sim.settle()
    (ship_eid,) = [e["effect_id"] for e in sim.effects(ship) if e["args"] == {"order_id": "u1"}]
    sim.action(recall).fails(permanent=True)
    try:
        sim.table(und_flags).update("u1", ship=False)
        sim.settle()
        assert sim._query("SELECT state FROM effect_state WHERE effect_id = %s", [ship_eid]) == [("confirmed",)]
        assert sim._query("SELECT action FROM stuck_compensations") == [("wh.recall",)]
        assert len([a for a in sim.action(recall).calls() if a.order_id == "u1"]) == 1
    finally:
        sim.action(recall).succeeds()


@pytest.mark.xfail(strict=True, reason="fixed in 11.3")
def test_t4_cold_chain(sim: Simulation) -> None:
    """A step whose reads form a 30-link chain, none of them cached, completes."""
    for i in range(31):
        sim.table(chain).insert({"id": str(i), "nxt": str(i + 1)})
    sim.start(chain_wf, "c4", {})
    try:
        try:
            sim.settle(timedelta(seconds=20))
        except TimeoutError:
            pass  # Asserted below: a livelocked case never records a run.
        runs = sim._query("SELECT status FROM runs WHERE workflow = 'chain' AND case_id = 'c4'")
        assert ("done",) in runs, runs
        assert sim.output(chain_wf, "c4", "walk") == "30"
    finally:
        sim.client.cancel(chain_wf, "c4")
