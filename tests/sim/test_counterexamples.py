"""The kernel review's counterexamples T1 to T7.

Each test asserts the behavior the kernel should have. The review described
each one. A body that returns without `ctx.end` stays reactive, as the
review's never-finishing steps did.

One Simulation serves the module, and each test uses its own workflows and case
IDs.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Action, Ctx, EffectError, Idempotent, Workflow, action, observable, view
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

IDEMPOTENT = Idempotent(ttl=timedelta(hours=1))


class Shipment(BaseModel):
    order_id: str


class Pay(BaseModel):
    order_id: str
    amount: int


class Decision(BaseModel):
    ship: bool


class Sku(BaseModel):
    sku: str


class Flag(BaseModel):
    n: int


class Link(BaseModel):
    nxt: str


class Pin(BaseModel):
    v: int


class Amount(BaseModel):
    amount: int


decisions = view("k.decisions", key="order_id", row=Decision)
fin_cases = view("k.fin_cases", key="order_id", row=Sku)
dl_flags = view("k.dl_flags", key="id", row=Flag)
chain = view("k.chain", key="id", row=Link)
pin = view("k.pin", key="id", row=Pin)
par_flags = view("k.par_flags", key="id", row=Flag)
amounts = view("k.amounts", key="id", row=Amount)
und_flags = view("k.und", key="id", row=Decision)
VIEWS = [decisions, dl_flags, chain, pin, par_flags, amounts, und_flags]


@action("wh.recall", key=("order_id",), idempotency=IDEMPOTENT)
def recall(args: Shipment, idempotency_key: str) -> None: ...


@action("wh.ship", key=("order_id",), idempotency=IDEMPOTENT, undo=recall)
def ship(args: Shipment, idempotency_key: str) -> None: ...


@action("pay.reverse", key=("order_id",), idempotency=IDEMPOTENT)
def unpay(args: Pay, idempotency_key: str) -> None: ...


@action("pay.out", key=("order_id",), idempotency=IDEMPOTENT, undo=unpay)
def pay(args: Pay, idempotency_key: str) -> None: ...


@observable("dl.ask")
async def question(text: str) -> str:
    raise NotImplementedError


# T1: a decision flips to ship, away, and back.
flip = Workflow("flip")


@flip.run
async def decide(ctx: Ctx, inp: dict) -> dict:
    d = ctx.rows(decisions).get(ctx.key)
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        await ctx.maintain(ship, Shipment(order_id=ctx.key))
    except EffectError as e:
        return {"shipped": False, "error": type(e).__name__}
    return {"shipped": True}


# T2: a case from a relation ends, then its row is deleted.
fin = Workflow("fin", cases=fin_cases, grace=timedelta(0))


@fin.run
async def fulfil(ctx: Ctx, row: Sku) -> str:
    await ctx.maintain(ship, Shipment(order_id=ctx.key))
    ctx.commit(ship, Shipment(order_id=ctx.key))  # Ending keeps nothing by itself.
    return ctx.end("shipped")


# T3: a run that suspends before reaching a sleep, between two that reach it.
dl = Workflow("dl")


@dl.run
async def waiter(ctx: Ctx, inp: dict) -> str:
    f = ctx.rows(dl_flags).get(ctx.key)
    if f is not None and f.n > 0:
        await ctx.observe(question, f"question {f.n}")
    await ctx.sleep(timedelta(hours=10), name="deadline")
    return ctx.end("woke")


# T4: a cold chain of data-dependent reads longer than 3 transactions of 8 fetches.
chain_wf = Workflow("chain")


@chain_wf.run
async def walk(ctx: Ctx, inp: dict) -> str:
    k = "0"
    for _ in range(30):
        k = ctx.rows(chain)[k].nxt
    return ctx.end(k)


# T5: a parent passes a child new input after the child ended.
echo = Workflow("echo")


@echo.run
async def say(ctx: Ctx, inp: dict) -> dict:
    return ctx.end(inp)


parent = Workflow("parent", children=[echo])


@parent.run
async def ask(ctx: Ctx, inp: dict) -> dict:
    v = ctx.rows(pin)[ctx.key].v
    got = await ctx.child(echo, ctx.key, {"v": v})
    return {"passed": v, "got": got["v"]}


# T6: a parent re-runs and suspends on an approval before it reaches ctx.child.
kid = Workflow("kid")


@kid.run
async def work(ctx: Ctx, inp: dict) -> str:
    await ctx.maintain(ship, Shipment(order_id=ctx.key))
    ctx.commit(ship, Shipment(order_id=ctx.key))  # Ending keeps nothing by itself.
    return ctx.end("ok")


par = Workflow("par", children=[kid])


@par.run
async def lead(ctx: Ctx, inp: dict) -> str:
    f = ctx.rows(par_flags).get(ctx.key)
    if f is not None and f.n > 0:
        await ctx.approval("go", show={"n": f.n})
    return await ctx.child(kid, ctx.key, {})


# T7: an amount is paid, then re-decided.
amt = Workflow("amt")


@amt.run
async def settle(ctx: Ctx, inp: dict) -> dict:
    a = ctx.rows(amounts)[ctx.key].amount
    # Not awaited: a re-decided amount replaces the one the case holds under the same key, and a run that
    # awaited the replacement would hold the old one and never see the new one sent.
    ctx.maintain(pay, Pay(order_id=ctx.key, amount=a))
    return {"paid": a}


# A shipment whose recall fails for good.
und = Workflow("und")


@und.run
async def und_decide(ctx: Ctx, inp: dict) -> bool:
    if ctx.rows(und_flags)[ctx.key].ship:
        await ctx.maintain(ship, Shipment(order_id=ctx.key))
    return True


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        flip,
        fin,
        dl,
        chain_wf,
        echo,
        parent,
        kid,
        par,
        amt,
        und,
        actions=[ship, recall, pay, unpay],
        observables=[question],
        views=VIEWS,
    ) as sim:
        sim.observable(question).returns("answer")
        yield sim


def latest(sim: Simulation, workflow: Workflow, case_id: str) -> tuple:
    """The (status, output, error) of the case's latest run: what it currently
    decides, sealed or not."""
    (row,) = sim._query(
        "SELECT status, output, error FROM latest WHERE workflow = %s AND case_id = %s", [workflow.name, case_id]
    )
    return row


def applied(sim: Simulation, a: Action, order_id: str) -> list:
    """The args of every call of `a` for `order_id` that succeeded."""
    return [args for args, _, ok in sim.action(a).log if args.order_id == order_id and ok]


def test_t1_redeclared_after_recall(sim: Simulation) -> None:
    """Ship, recall, ship again: the second ship happens under the effect's next issue."""
    sim.table(decisions).insert({"order_id": "o1", "ship": True})
    sim.start(flip, "o1", {})
    sim.settle()
    sim.table(decisions).update("o1", ship=False)
    sim.settle()
    assert len(applied(sim, recall, "o1")) == 1
    sim.table(decisions).update("o1", ship=True)
    sim.settle()
    _, out, _ = latest(sim, flip, "o1")
    assert len(applied(sim, ship, "o1")) == 2 and out == {"shipped": True}, out


def test_t2_row_delete_after_finish(sim: Simulation) -> None:
    """An ended case keeps its effects when its source row goes away."""
    sim.cases(fin).insert({"order_id": "f1", "sku": "x"})
    sim.settle()
    res = sim.result(fin, "f1")
    assert res is not None and res.status == "done"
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
    rows = sim._query(
        "SELECT r.version, i.fire_at::text FROM runs r "
        "JOIN intents i ON i.run_id = r.run_id AND i.kind = 'read' AND i.key LIKE 'after:%%' "
        "WHERE r.workflow = 'dl' AND r.case_id = 'd1' ORDER BY r.version"
    )
    assert len(rows) >= 2
    assert len({fire_at for _, fire_at in rows}) == 1, rows


def test_t5_child_input_mismatch(sim: Simulation) -> None:
    """A parent that passes an ended child different input fails, rather than
    receiving the result for the old input."""
    sim.table(pin).insert({"id": "p1", "v": 1})
    sim.start(parent, "p1", {})
    sim.settle()
    assert latest(sim, parent, "p1")[1] == {"passed": 1, "got": 1}
    sim.table(pin).update("p1", v=2)
    sim.settle()
    status, _, error = latest(sim, parent, "p1")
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


def test_t4_cold_chain(sim: Simulation) -> None:
    """A step whose reads form a 30-link chain, none of them cached, completes."""
    for i in range(31):
        sim.table(chain).insert({"id": str(i), "nxt": str(i + 1)})
    sim.start(chain_wf, "c4", {})
    sim.settle()
    assert sim.output(chain_wf, "c4") == "30"
