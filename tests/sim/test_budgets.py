"""Budgets through the real engines and runtimes: partitions, refusal, several budgets on one action, spend
that stops counting when an effect fails or is undone, and first-come admission. On Materialize, also the
`budget_usage` and `held` views.

One simulation per engine serves the module. Each test uses its own case IDs and customers.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.ddir.server import server_binary
from mz_agents.sdk import (
    Budget,
    BudgetExceededError,
    Ctx,
    EffectFailedError,
    PermanentError,
    Rate,
    Workflow,
    action,
    view,
)
from mz_agents.testing import Simulation


class Job(BaseModel):
    mode: str
    customer: str
    cents: int


class Refund(BaseModel):
    order_id: str
    customer: str
    cents: int


class Ship(BaseModel):
    order_id: str


jobs = view("b.jobs", key="id", row=Job)
wf = Workflow("budget_jobs", cases=jobs)

MONTH = timedelta(days=30)
# The shared value budget's window. Simulations compress time 600 times, so this is 24 seconds of real time:
# long enough that a slow run decides d-2 while d-1 still counts.
WINDOW = timedelta(hours=4)


@action("b.reverse", key=("order_id",))
def reverse(args: Refund, idempotency_key: str) -> None: ...


@action(
    "b.refund",
    key=("order_id",),
    undo=reverse,
    budget=[
        Budget(per=("customer",), rate=Rate(2, per=MONTH), on_exceed="fail", name="per_customer"),
        Budget(value=lambda r: r.cents, value_limit=1_000, window=WINDOW, name="shared"),
    ],
)
def refund(args: Refund, idempotency_key: str) -> None:
    if args.order_id.endswith("-declined"):
        raise PermanentError("card declined")


@action("b.ship", key=("order_id",), budget=Budget(rate=Rate(1, per=timedelta(hours=1))))
def ship(args: Ship, idempotency_key: str) -> None: ...


@wf.run
async def body(ctx: Ctx, job: Job) -> str:
    if job.mode == "ship":
        await ctx.commit(ship, Ship(order_id=ctx.key))
        return "shipped"
    try:
        await ctx.maintain(refund, Refund(order_id=ctx.key, customer=job.customer, cents=job.cents))
    except BudgetExceededError as e:
        return f"refused:{e.budget}"
    except EffectFailedError:
        return "failed"
    return "refunded"


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_AGENTS_DDIR_SERVER to a ddir_server binary")
        from mz_agents.ddir.testing import DdirSimulation as make
    else:
        request.getfixturevalue("mz")
        make = Simulation
    with make(wf, actions=[refund, reverse, ship], views=[jobs]) as sim:
        sim.action(refund).runs(refund)  # The real body: it declines some orders.
        yield sim


def on_materialize(sim: Any) -> bool:
    """Whether `sim` runs the Materialize engine, whose SQL views tests may query."""
    return isinstance(sim, Simulation)


def start(sim: Any, case: str, customer: str, cents: int = 100, mode: str = "refund") -> None:
    sim.cases(wf).insert({"id": case, "mode": mode, "customer": customer, "cents": cents})


def output(sim: Any, case: str) -> object:
    result = sim.result(wf, case)
    return None if result is None else result.output


def usage(sim: Any, action_name: str, budget: str) -> list[tuple]:
    return sim._query(
        "SELECT part, rate_used, rate_count, value_used, value_limit, over FROM budget_usage"
        " WHERE action = %s AND budget = %s ORDER BY part",
        [action_name, budget],
    )


def test_a_partitioned_budget_limits_each_customer_and_refuses_past_it(sim: Any) -> None:
    for case in ("p-1", "p-2"):
        start(sim, case, "alice")
    sim.settle()
    start(sim, "p-3", "alice")
    start(sim, "p-4", "bob")
    sim.settle()
    assert [output(sim, c) for c in ("p-1", "p-2", "p-3")] == ["refunded", "refunded", "refused:per_customer"]
    assert output(sim, "p-4") == "refunded", "another customer has a budget of its own"
    applied = sorted(r.order_id for r in sim.action(refund).applied())
    assert "p-3" not in applied and {"p-1", "p-2", "p-4"} <= set(applied)
    if on_materialize(sim):
        assert ('["alice"]', 2, 2, 0, None, 0) in usage(sim, "b.refund", "per_customer")


def test_an_undone_effect_returns_its_spend(sim: Any) -> None:
    for case in ("u-1", "u-2"):
        start(sim, case, "carol")
    sim.settle()
    sim.stop(wf, "u-1")  # The case ends, so its maintained refund is undone.
    sim.settle()
    assert any(r.order_id == "u-1" for r in sim.action(reverse).applied())
    start(sim, "u-3", "carol")
    sim.settle()
    assert output(sim, "u-3") == "refunded", "the compensated refund no longer counts"


def test_a_failed_effect_spends_nothing(sim: Any) -> None:
    start(sim, "f-1-declined", "dave")
    sim.settle()
    assert output(sim, "f-1-declined") == "failed"
    for case in ("f-2", "f-3"):
        start(sim, case, "dave")
    sim.settle()
    assert [output(sim, c) for c in ("f-2", "f-3")] == ["refunded", "refunded"]


def test_every_budget_of_an_action_must_have_room(sim: Any) -> None:
    """The shared value budget covers every customer and waits: a refund that would pass it is held,
    while the customer's own budget has room."""
    sim.advance(WINDOW)  # Earlier tests' refunds leave the window.
    start(sim, "d-1", "erin", 900)
    sim.settle()
    start(sim, "d-2", "frank", 300)
    sim.settle()
    assert output(sim, "d-1") == "refunded" and output(sim, "d-2") is None, "d-2 waits for the shared budget"
    if on_materialize(sim):
        held = sim._query("SELECT why FROM held WHERE action = 'b.refund' AND key = %s", ['["d-2"]'])
        assert held == [("over budget",)]
    sim.advance(WINDOW)
    assert output(sim, "d-2") == "refunded"


def test_effects_competing_for_a_budget_are_admitted_in_the_order_their_settle_windows_ended(
    sim: Any,
) -> None:
    start(sim, "s-0", "-", mode="ship")
    sim.settle()  # The hourly budget is spent.
    order = ["s-3", "s-1", "s-4", "s-2"]
    for case in order:
        start(sim, case, "-", mode="ship")
        sim.settle()
    admitted = []
    for _ in order:
        sim.advance(timedelta(hours=1))
        admitted += [c for c in order if c not in admitted and output(sim, c) == "shipped"]
    assert admitted == order
