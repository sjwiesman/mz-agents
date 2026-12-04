"""Steps, loops, events and signals on both engines, with the workflows of tests/sim/test_body.py and a few
of their own. Only what both simulations offer is used."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from examples.workflows.assistant import app as assistant
from mz_workflows import Ctx, SignalTimeoutError, Workflow, action, observable
from mz_workflows.client import CaseResult
from mz_workflows.ddir.server import server_binary
from tests.sim.test_body import (
    WORKFLOWS as BODY_WORKFLOWS,
    ask,
    assess,
    chat,
    echo,
    fixed,
    flags,
    gates,
    mail,
    mark,
    orders,
    outer,
    sealer,
    stepper,
)

WAIT = timedelta(seconds=60)

listener = Workflow("listener")


@listener.run
async def listen(ctx: Ctx, inp: dict) -> Any:
    try:
        return ctx.end(await ctx.signal("go", timeout=timedelta(hours=1)))
    except SignalTimeoutError:
        return ctx.end("timed out")


class Page(BaseModel):
    items: int
    cursor: int | None


@observable("pages.list")
async def list_page(cursor: int) -> Page:
    raise NotImplementedError


class Total(BaseModel):
    id: str
    items: int


@action("pages.report", key=("id",))
async def report(args: Total, idempotency_key: str) -> None: ...


pager = Workflow("pager")


@pager.run
async def page_through(ctx: Ctx, inp: dict) -> int:
    init: dict[str, Any] = {"cursor": 0, "items": 0}
    pages = ctx.loop("pages", init=init)
    async for it in pages:
        page = await ctx.observe(list_page, it.state["cursor"])
        it.state = {"cursor": page.cursor, "items": it.state["items"] + page.items}
        if page.cursor is None:
            it.stop()
    await ctx.commit(report, Total(id=ctx.key, items=pages.state["items"]))
    return ctx.end(pages.state["items"])


def pages(cursor: int) -> Page:
    return Page(items=10, cursor=None if cursor >= 3 else cursor + 1)


WORKFLOWS = [*BODY_WORKFLOWS, listener, pager, assistant.wf]
ACTIONS = [mark, mail, report, assistant.send]
TOOLS = [ask, list_page, assistant.search, assistant.decide]
VIEWS = [flags, gates, orders]


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
        from mz_workflows.ddir.testing import DdirSimulation as make
    else:
        request.getfixturevalue("mz")
        from mz_workflows.testing import Simulation as make
    with make(*WORKFLOWS, actions=ACTIONS, observables=TOOLS, views=VIEWS, time_scale=1800) as s:
        s.observable(ask).returns("verdict")
        s.observable(list_page).returns(pages)
        s.observable(assistant.search).returns(lambda q: [])
        s.observable(assistant.decide).returns(assistant.llm)
        yield s


def test_return_seals_case(sim: Any) -> None:
    sim.table(flags).insert({"id": "r1", "n": 1})
    assert sim.start(sealer, "r1", {"flag": "r1"}).result(WAIT).output == "done 1"
    sim.table(flags).update("r1", n=2)
    sim.settle()
    assert sim.result(sealer, "r1").output == "done 1"


def test_step_fixed_once_returned(sim: Any) -> None:
    sim.table(flags).insert({"id": "x1", "n": 1})
    sim.start(fixed, "x1", {"flag": "x1", "gate": "x1"})
    sim.settle()
    assert sim.output(fixed, "x1", assess, "x1") == "verdict"
    asked = [p for (p,) in sim.observable(ask).calls() if p.startswith("assess")]
    sim.table(flags).update("x1", n=2)  # A read inside the step changes after it returned.
    sim.settle()
    assert [p for (p,) in sim.observable(ask).calls() if p.startswith("assess")] == asked
    sim.table(gates).insert({"id": "x1", "open": True})
    assert sim.case(fixed, "x1").result(WAIT).output == "verdict"


def test_step_identity(sim: Any) -> None:
    sim.table(flags).insert({"id": "i1", "n": 1})
    sim.start(stepper, "i1", {"flag": "i1", "gate": "i1"})
    sim.settle()
    sim.table(flags).update("i1", n=2)  # No key, new args: a second scope.
    sim.settle()
    sim.table(gates).insert({"id": "i1", "open": True})
    assert sim.case(stepper, "i1").result(WAIT).output == 4
    sim.settle()
    assert {m.id for m in sim.action(mark).applied()} >= {"i1/1", "i1/2"}

    sim.table(flags).insert({"id": "i2", "n": 1})
    sim.start(stepper, "i2", {"flag": "i2", "gate": "i2", "keyed": True})
    sim.settle()
    sim.table(flags).update("i2", n=2)  # Key "k" with new args.
    res = sim.case(stepper, "i2").result(WAIT)
    assert res.status == "failed" and res.error.startswith("StepInputChangedError")


def test_each_settles_iterations(sim: Any) -> None:
    sim.table(orders).insert({"id": "e1", "total": 10})
    sim.start(chat, "e1", {"gate": "e1"})
    sim.send(chat, "e1", "message", {"text": "hi", "order": "e1"})
    sim.settle()

    def asked(text: str) -> int:
        return len([p for (p,) in sim.observable(ask).calls() if p.startswith(f"answer {text}")])

    assert asked("hi") == 1 and sim.output(chat, "e1", scope="each:turns:0") == 1
    sim.table(orders).update("e1", total=20)  # Read by turn 0, which is settled.
    sim.send(chat, "e1", "message", {"text": "bye", "order": "e1"})
    sim.settle()
    assert asked("hi") == 1 and asked("bye") == 1
    sim.table(gates).insert({"id": "e1", "open": True})
    assert sim.case(chat, "e1").result(WAIT).output == 2
    sim.settle()
    assert sorted(m.id for m in sim.action(mail).applied() if m.id.startswith("e1/")) == ["e1/0", "e1/1"]


def test_iteration_waiting_outside_its_loop_wakes(sim: Any) -> None:
    sim.table(gates).insert({"id": "w-outer", "open": True})
    sim.table(flags).insert({"id": "w1", "n": 1})
    h = sim.start(outer, "w1", {"outer": "w-outer", "flag": "w1", "gate": "w-gate"})
    sim.settle()
    assert sim.result(outer, "w1") is None  # The iteration waits on its gate.
    sim.table(gates).delete("w-outer")
    sim.table(flags).update("w1", n=2)
    sim.settle()
    sim.table(gates).insert({"id": "w-outer", "open": True})
    sim.settle()
    sim.table(gates).insert({"id": "w-gate", "open": True})
    assert h.result(WAIT).output == "a2"


def test_a_case_started_without_input_runs_on_none(sim: Any) -> None:
    assert sim.start(echo, "v2").result(WAIT).output is None


def test_a_loop_runs_to_its_stop_and_is_reused(sim: Any) -> None:
    assert sim.start(pager, "p1").result(WAIT).output == 40
    assert [c for (c,) in sim.observable(list_page).calls()].count(0) == 1  # Each page asked once.
    assert [t.items for t in sim.action(report).applied() if t.id == "p1"] == [40]


def test_a_signal_returns_the_first_event(sim: Any) -> None:
    sim.start(listener, "s1")
    sim.settle()
    sim.send(listener, "s1", "go", "first")
    sim.send(listener, "s1", "go", "second")
    assert sim.case(listener, "s1").result(WAIT).output == "first"


def test_a_signal_times_out(sim: Any) -> None:
    h = sim.start(listener, "s2")
    sim.settle()
    sim.advance(timedelta(hours=1))
    assert h.result(WAIT) == CaseResult("done", "timed out")


def test_the_assistant_answers_each_message_once(sim: Any) -> None:
    """The assistant example: one iteration per message, a reply sent per turn, and a goodbye ends it."""
    sim.start(assistant.wf, "c-1", {"user": "Dana"})
    sim.send(assistant.wf, "c-1", "message", {"text": "Where is my order?"})
    sim.settle()
    sim.send(assistant.wf, "c-1", "message", {"text": "bye"})
    sim.advance(timedelta(minutes=1))
    sent = [m for m in sim.action(assistant.send).applied() if m.conversation == "c-1"]
    assert sorted(m.turn for m in sent) == [0, 1]
    assert sim.result(assistant.wf, "c-1") == CaseResult("done", {"turns": 2})
