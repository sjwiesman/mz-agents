"""A property of the automatic undo, over random flag flips, approvals and
runtime restarts: an undo never runs while a live case owns, or holds, the
effect it compensates."""

from __future__ import annotations

import itertools
import threading
from collections.abc import Iterator
from datetime import timedelta

import psycopg
import pytest
from hypothesis import HealthCheck, Phase, example, given, settings, strategies as st
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action, view
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Flag(BaseModel):
    n: int


class Ship(BaseModel):
    order: str


flags = view("prop.flags", key="id", row=Flag)


@action("prop.unship", key=("order",))
def unship(args: Ship, idempotency_key: str) -> None: ...


@action("prop.ship", key=("order",), undo=unship)
def ship(args: Ship, idempotency_key: str) -> None: ...


# Flag 0: nothing. Flag 1: an approved shipment, in a step. Flag 2: a shipment
# of another order, in the body.
wf = Workflow("prop")


@wf.step
async def approved_ship(ctx: Ctx, order: str) -> str:
    d = await ctx.approval("go", show={"order": order}, material=("order",))
    if d.outcome != "approved":
        return "declined"
    await ctx.act(ship, Ship(order=order))
    return "shipped"


@wf.run
async def body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    n = ctx.get(flags, ctx.key).n
    if n == 1:
        return await ctx.step(approved_ship, f"{ctx.key}-a")
    if n == 2:
        await ctx.act(ship, Ship(order=f"{ctx.key}-b"))
        return "shipped b"
    return "off"


class Watch:
    """Checks, as each undo runs, that no live case owns its target."""

    def __init__(self, url: str) -> None:
        self.conn = psycopg.connect(url, autocommit=True)
        self.conn.execute("SET search_path = agents, public")
        self.lock = threading.Lock()
        self.undone: list[str] = []
        self.violations: list[str] = []

    def check(self, args: Ship, idempotency_key: str) -> None:
        with self.lock:
            (target,) = self.conn.execute(
                "SELECT compensates FROM effect_state WHERE effect_id = %s", [idempotency_key]
            ).fetchone()
            owners = self.conn.execute(
                "SELECT workflow, case_id, held FROM owned WHERE kind = 'effect' AND ref = %s", [target]
            ).fetchall()
            self.undone.append(target)
            if owners:
                self.violations.append(f"undo of {target} ({args.order}) ran while owned by {owners}")


@pytest.fixture(scope="module")
def sim() -> Iterator[tuple[Simulation, Watch]]:
    with Simulation(wf, actions=[ship, unship], views=[flags], time_scale=1800) as s:
        watch = Watch(s.url)
        s.action(unship).runs(watch.check)
        yield s, watch
        watch.conn.close()


CASES = ("c0", "c1")
OPS = st.lists(
    st.one_of(
        st.tuples(st.just("flip"), st.sampled_from(CASES), st.sampled_from((0, 1, 2))),
        st.tuples(st.just("approve"), st.sampled_from(CASES), st.sampled_from(("approved", "rejected"))),
        st.tuples(st.just("restart"), st.just(""), st.just(0)),
    ),
    min_size=1,
    max_size=6,
)
_examples = itertools.count()


# Each example takes seconds against the emulator, so the run is bounded and a
# failure is reported as found, without shrinking.
@settings(
    max_examples=8,
    deadline=None,
    phases=(Phase.explicit, Phase.reuse, Phase.generate),
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(ops=OPS)
@example(
    ops=[
        ("restart", "", 0),
        ("flip", "c0", 1),
        ("flip", "c0", 2),
        ("flip", "c0", 1),
        ("restart", "", 0),
        ("restart", "", 0),
    ]
)
def test_no_compensation_while_owned(sim: tuple[Simulation, Watch], ops: list[tuple[str, str, object]]) -> None:
    s, watch = sim
    k = next(_examples)
    case = {c: f"e{k}{c}" for c in CASES}
    for c in CASES:
        s.table(flags).insert({"id": case[c], "n": 0})
        s.start(wf, case[c])
    s.settle()
    flag = dict.fromkeys(CASES, 0)
    for op, c, arg in ops:
        if op == "flip":
            flag[c] = int(arg)  # type: ignore[call-overload]
            s.table(flags).update(case[c], n=arg)
        elif op == "approve":
            for a in s.approvals():
                if a.case_id.startswith(f"{case[c]}/"):
                    s.respond(a, arg)  # type: ignore[arg-type]
        else:
            s.restart()
        s.settle()
    # A body suspended on an approval holds the shipments it omits, so the
    # approvals left open are declined to let every body return.
    for _ in range(4):
        asks = [a for a in s.approvals() if a.case_id.split("/")[0] in case.values()]
        if not asks:
            break
        for a in asks:
            s.respond(a, "rejected")
        s.settle()
    assert watch.violations == []
    # Every shipment of an order the case no longer wants has been undone.
    for c in CASES:
        unwanted = [f"{case[c]}-a"] * (flag[c] != 1) + [f"{case[c]}-b"] * (flag[c] != 2)
        live = [
            o
            for (o,) in s._query(
                "SELECT args ->> 'order' FROM effect_state WHERE action = 'prop.ship' AND state = 'confirmed'"
            )
            if o in unwanted
        ]
        assert live == [], f"{case[c]} with flag {flag[c]} still has shipments {live}"
