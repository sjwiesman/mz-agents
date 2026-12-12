"""The cold reference of `replay_oracle` on the loops later phases make incremental.

A trace must not depend on which keys the snapshot held before the body ran: an execution that reuses
recorded work starts with a different snapshot from a cold one, and must still decide the same."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Workflow, observable, view
from mz_workflows.agents import Read, model, run_agent
from mz_workflows.agents.testing import Turn, scripted
from mz_workflows.protocol.keys import input_key, result_key, row_key
from mz_workflows.protocol.models import Call
from mz_workflows.protocol.objects import expand

from .replay_oracle import World, answer_calls, cold_trace

HOPS = 6


class Item(BaseModel):
    item_id: str
    v: int


class Cursor(BaseModel):
    n: int = 0
    total: int = 0


items = view("t.items", key="item_id", row=Item, description="An item.")


def moves(turn: Turn) -> list[tuple[str, Any]] | str:
    n = sum(1 for name, _ in turn.calls if name == "lookup")
    return [("lookup", {"item_id": f"i{n}"})] if n < HOPS else "done"


ask = scripted(moves)
llm = model("llm.t", ask, version="1")


@observable("t.page", version="1")
async def page(n: int) -> int:
    return n * 10


agent_wf = Workflow("agent")


@agent_wf.run
async def decide(ctx: Ctx, _: dict) -> str:
    tools = [Read(items, fields=("v",), name="lookup")]
    return (await run_agent(ctx, llm, "find the items", name="agent", tools=tools, max_turns=HOPS + 2)).output


paging = Workflow("paging")


@paging.run
async def pages(ctx: Ctx, _: dict) -> int:
    loop = ctx.loop("pages", init=Cursor())
    async for it in loop:
        got = await ctx.observe(page, it.state.n)
        it.state = Cursor(n=it.state.n + 1, total=it.state.total + got)
        if it.state.n == HOPS:
            it.stop()
    return loop.state.total


chat = Workflow("chat")


@chat.run
async def converse(ctx: Ctx, _: dict) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=0)
    async for turn in turns:
        turn.state = turn.state + len(turn.item["text"])
    return turns.state


APP = App([agent_wf, paging, chat], observables=[llm, page], views=[items], code_version="oracle")


def answer(call: Call) -> Any:
    """What the scripted observables answer: the model as `model` would record it, a page by its body."""
    args = call.request.args
    assert isinstance(args, list)
    first: Any = args[0]
    if call.request.observable == llm.name:
        content = ask(first)
        called = any(b["type"] == "tool_use" for b in content)
        return {"content": content, "stop_reason": "tool_use" if called else "end_turn", "usage": {}}
    return int(first) * 10


def world_for(workflow: str) -> World:
    w = World({input_key(workflow, "c"): {}})
    for i in range(HOPS):
        w.values[row_key(items.relation, f"i{i}", "v")] = i
    return w


@pytest.mark.parametrize("workflow", ["agent", "paging"])
def test_trace_does_not_depend_on_prefill(workflow: str) -> None:
    """Every call answered, a run from an empty snapshot and one from the whole world decide the same."""
    world = world_for(workflow)
    done = answer_calls(APP, workflow, "c", world, answer)
    assert done.response.status == "done"
    lazy = cold_trace(APP, workflow, "c", world)
    warm = cold_trace(APP, workflow, "c", world, prefill=True)
    assert lazy.normalized == warm.normalized == done.normalized
    assert warm.attempts <= lazy.attempts


def test_agent_answer_is_the_scripted_one() -> None:
    world = world_for("agent")
    done = answer_calls(APP, "agent", "c", world, answer)
    assert done.response.output == "done"
    premises = {r.key for r in done.response.reads if r.premise}
    assert {row_key(items.relation, f"i{i}", "v") for i in range(HOPS)} <= premises


def test_paging_loop_reads_one_checkpoint() -> None:
    """With no seal yet, every iteration runs in the one invocation and ends in it."""
    world = world_for("paging")
    done = answer_calls(APP, "paging", "c", world, answer)
    assert done.response.output == sum(i * 10 for i in range(HOPS))
    assert len(done.response.scopes_done) == HOPS


def test_events_loop_decides_the_same_on_any_snapshot() -> None:
    world = World({input_key("chat", "c"): {}}, {("chat", "c", "message"): [{"text": "ab"}, {"text": "cde"}]})
    lazy = cold_trace(APP, "chat", "c", world)
    warm = cold_trace(APP, "chat", "c", world, prefill=True)
    assert lazy.normalized == warm.normalized
    assert lazy.response.output == 5


def test_an_agent_run_reuses_every_turn_an_earlier_run_recorded() -> None:
    """Each answer runs the agent again. A run reuses the turns recorded before it, so it runs the turn the
    answer completes and the one that asks next, decides as a cold run does, and a changed row runs the
    turns from the first that read it."""
    import mz_workflows.sdk._fold as fold

    ran: list[int] = []
    run = fold._Fold._run

    def counted(self: Any, index: int, state: Any) -> Any:
        if self.name == "agent":
            ran.append(index)
        return run(self, index, state)

    fold._Fold._run = counted
    try:
        world, folds = world_for("agent"), {}
        for _ in range(HOPS + 2):
            cold = cold_trace(APP, "agent", "c", world, prefill=True)
            ran.clear()
            trace = cold_trace(APP, "agent", "c", world, folds=folds, prefill=True)
            assert trace.normalized == cold.normalized
            assert len(set(ran)) <= 2, ran  # The turn answered and the one that asks; a miss runs them again.
            world.objects.update(trace.response.objects)
            folds = trace.response.folds
            if not trace.response.calls:
                break
            for call in trace.response.calls:
                args = expand(call.request.args, world.objects.__getitem__)
                given = call.model_copy(update={"request": call.request.model_copy(update={"args": args})})
                world.values[result_key(call.fingerprint)] = {"result": answer(given), "error": None}
        assert trace.response.output == "done"

        ran.clear()
        assert cold_trace(APP, "agent", "c", world, folds=folds, prefill=True).response.output == "done"
        assert ran == []  # Nothing changed: no turn runs.

        world.values[row_key(items.relation, "i3", "v")] = 99
        ran.clear()
        changed = cold_trace(APP, "agent", "c", world, folds=folds, prefill=True)
        # Turn 3 read i3 and runs again; turn 4 asks the model with what it was told now.
        assert set(ran) == {3, 4} and changed.response.calls
    finally:
        fold._Fold._run = run
