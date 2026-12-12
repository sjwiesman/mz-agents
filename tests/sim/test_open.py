"""Live cases and waiting with deadlines through the real engine and runtime:
a body that returns without `ctx.end`, `rows.until`, `ctx.signal` and observable
timeouts.

The module's Simulation compresses time 1800-fold, so one hour takes two
seconds.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, ObservableTimeoutError, Retry, SignalTimeoutError, Workflow, action, observable, view
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)
HOUR = timedelta(hours=1)
# Long enough (twelve seconds of real time) that a start, an update and two
# settles on Materialize all finish before the deadline.
WATCH = timedelta(hours=6)


class Pay(BaseModel):
    open_chargeback: bool


class Flag(BaseModel):
    n: int


class Refund(BaseModel):
    order: str
    cents: int


class Mark(BaseModel):
    id: str


pays = view("open.pays", key="id", row=Pay)
flags = view("open.flags", key="id", row=Flag)


@action("open.unrefund", key=("order",))
async def unrefund(args: Refund, idempotency_key: str) -> None: ...


@action("open.refund", key=("order",), undo=unrefund)
async def refund(args: Refund, idempotency_key: str) -> str:
    raise NotImplementedError


@action("open.unmark", key=("id",))
async def unmark(args: Mark, idempotency_key: str) -> None: ...


@action("open.mark", key=("id",), undo=unmark)
async def mark(args: Mark, idempotency_key: str) -> None: ...


@observable("open.lookup", retry=Retry(max_attempts=2, backoff=timedelta(hours=3)))
async def lookup(q: str) -> str:
    raise NotImplementedError


# The chargeback shape: the case stays live, and a chargeback opened after the
# refund makes a completed run withdraw it.
chargeback = Workflow("chargeback")


@chargeback.step
async def choose(ctx: Ctx, order: str) -> int:
    return 300


@chargeback.run
async def chargeback_body(ctx: Ctx, inp: dict) -> str:
    if ctx.rows(pays)[inp["order"]].open_chargeback:
        return "chargeback"
    cents = await ctx.step(choose, inp["order"])
    await ctx.maintain(refund, Refund(order=inp["order"], cents=cents))
    return "refunded"


watcher = Workflow("watcher")


@watcher.run
async def watcher_body(ctx: Ctx, inp: dict) -> int:
    n = ctx.rows(flags)[inp["flag"]].n
    await ctx.sleep(WATCH, name="watch")
    return ctx.end(n)


# Marks while the flag is 1, and raises while it is 2.
raiser = Workflow("raiser")


@raiser.run
async def raiser_body(ctx: Ctx, inp: dict) -> str:
    n = ctx.rows(flags)[inp["flag"]].n
    if n == 2:
        raise ValueError("cannot decide")
    await ctx.maintain(mark, Mark(id=inp["flag"]))
    return "marked"


waiter = Workflow("waiter")


@waiter.run
async def waiter_body(ctx: Ctx, inp: dict) -> int | None:
    row = await ctx.rows(flags).until(inp["flag"], lambda r: r.n > 5, timeout=HOUR)
    return ctx.end(None if row is None else row.n)


listener = Workflow("listener")


@listener.run
async def listener_body(ctx: Ctx, inp: dict) -> str:
    try:
        return ctx.end(await ctx.signal("go", timeout=HOUR))
    except SignalTimeoutError:
        return ctx.end("timed out")


asker = Workflow("asker")


@asker.run
async def asker_body(ctx: Ctx, inp: dict) -> str:
    try:
        return ctx.end(await ctx.observe(lookup, inp["q"], timeout=HOUR))
    except ObservableTimeoutError:
        return ctx.end("timed out")


WORKFLOWS = [chargeback, watcher, raiser, waiter, listener, asker]


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        *WORKFLOWS, actions=[refund, unrefund, mark, unmark], observables=[lookup], views=[pays, flags], time_scale=1800
    ) as s:
        s.action(refund).runs(lambda args, key: f"RF-{args.order}")
        yield s


def latest_output(sim: Simulation, workflow: str, case_id: str) -> object:
    rows = sim._query("SELECT status, output FROM latest WHERE workflow = %s AND case_id = %s", [workflow, case_id])
    return rows[0] if rows else None


def orphaned(sim: Simulation, action: str) -> list[str]:
    return [r[0] for r in sim._query("SELECT effect_id FROM orphans WHERE action = %s", [action])]


def test_live_case_undoes_after_return(sim: Simulation) -> None:
    sim.table(pays).insert({"id": "o1", "open_chargeback": False})
    sim.start(chargeback, "k1", {"order": "o1"})
    sim.settle()
    assert [r.order for r in sim.action(refund).applied()] == ["o1"]
    assert latest_output(sim, "chargeback", "k1") == ("done", "refunded")
    assert sim.result(chargeback, "k1") is None  # Returned without ctx.end, so live.
    assert sim.outcome(chargeback, "k1") == "refunded"
    assert orphaned(sim, "open.refund") == []

    sim.table(pays).update("o1", open_chargeback=True)  # After the refund.
    sim.settle()
    assert latest_output(sim, "chargeback", "k1") == ("done", "chargeback")
    assert [r.order for r in sim.action(unrefund).applied()] == ["o1"]
    assert sim.result(chargeback, "k1") is None


def test_sleep_then_end_seals_at_deadline(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "w1", "n": 1})
    h = sim.start(watcher, "w1", {"flag": "w1"})
    sim.settle()
    assert sim.result(watcher, "w1") is None
    sim.table(flags).update("w1", n=2)  # Still reactive before the deadline.
    sim.settle()
    assert latest_output(sim, "watcher", "w1") == ("pending", None)
    assert h.result(WAIT).output == 2
    sim.table(flags).update("w1", n=3)  # Sealed: nothing re-runs.
    sim.settle()
    res = sim.result(watcher, "w1")
    assert res is not None and res.output == 2


def test_live_then_raise_holds(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "r1", "n": 1})
    sim.start(raiser, "r1", {"flag": "r1"})
    sim.settle()
    assert [m.id for m in sim.action(mark).applied()] == ["r1"]

    sim.table(flags).update("r1", n=2)  # The body raises: the failed run holds the mark.
    sim.settle()
    assert latest_output(sim, "raiser", "r1") == ("failed", None)
    assert orphaned(sim, "open.mark") == []
    assert sim._query("SELECT count(*) FROM finished WHERE workflow = 'raiser'") == [(0,)]

    sim.table(flags).update("r1", n=1)  # A read changes: it re-runs, and decides again.
    sim.settle()
    assert latest_output(sim, "raiser", "r1") == ("done", "marked")
    assert sim.result(raiser, "r1") is None and orphaned(sim, "open.mark") == []
    assert sim.action(unmark).calls() == []


def test_until_returns_none_on_timeout(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "u1", "n": 1})
    sim.table(flags).insert({"id": "u2", "n": 1})
    late = sim.start(waiter, "u1", {"flag": "u1"})
    met = sim.start(waiter, "u2", {"flag": "u2"})
    sim.settle()
    sim.table(flags).update("u2", n=7)
    assert met.result(WAIT).output == 7
    assert late.result(WAIT).output is None


def test_signal_timeout(sim: Simulation) -> None:
    sent = sim.start(listener, "s1")
    silent = sim.start(listener, "s2")
    sim.settle()
    sim.send(listener, "s1", "go", "first")
    sim.send(listener, "s1", "go", "second")
    assert sent.result(WAIT).output == "first"
    assert silent.result(WAIT).output == "timed out"


def test_observation_answered_before_its_timeout(sim: Simulation) -> None:
    sim.observable(lookup).returns(lambda q: f"found {q}")
    assert sim.start(asker, "t1", {"q": "x"}).result(WAIT).output == "found x"
