"""A History in a loop's state and a model's argument, on both engines: the observable is given the
values, every turn stores only the objects it built, and maintenance keeps every object a kept run
reaches."""

from __future__ import annotations

from typing import Any

import pytest

from mz_workflows import Ctx, Workflow, observable
from mz_workflows.protocol.objects import history_values
from mz_workflows.sdk.history import History
from tests.scenarios.conftest import simulate

chat = Workflow("history.chat")


@observable("history.reply", version="1")
async def reply(messages: list[dict[str, str]]) -> str:
    raise AssertionError("scripted in the test")


@chat.run
async def chat_body(ctx: Ctx, _: Any) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=History())
    async for t in turns:
        asked = t.state.append({"role": "user", "content": t.item})
        answer = await ctx.observe(reply, asked)
        t.state = asked.append({"role": "assistant", "content": answer})
    return len(turns.state)


@pytest.fixture(scope="module")
def sim(engine: str) -> Any:
    with simulate(engine, chat, observables=[reply]) as s:
        yield s


def _objects(sim: Any) -> dict[str, Any]:
    from mz_workflows.protocol import wire

    if hasattr(sim, "_query"):
        return {oid: wire.loads(body) for oid, body in sim._query("SELECT DISTINCT oid, body FROM objects")}
    return {oid: wire.loads(body) for oid, body in sim.runtime.store.objects.items()}


def test_a_history_is_stored_once_and_the_model_sees_its_values(sim: Any) -> None:
    sim.observable(reply).returns(lambda messages: f"re {messages[-1]['content']} after {len(messages)}")
    sim.start(chat, "h1", None)
    sim.settle()
    for text in ["a", "b", "c", "d"]:
        sim.send(chat, "h1", "message", text)
        sim.settle()
    assert sim.outcome(chat, "h1") == 8
    asked = [m for (m,) in sim.observable(reply).calls()]
    assert [len(m) for m in asked] == [1, 3, 5, 7]
    assert asked[-1][-2:] == [{"role": "assistant", "content": "re c after 5"}, {"role": "user", "content": "d"}]

    objects = _objects(sim)
    final = History(asked[-1] + [{"role": "assistant", "content": "re d after 7"}])
    assert final.oid in objects
    assert history_values(final.oid, objects.__getitem__) == final.materialize()
    # Eight messages are one leaf each, and every node is stored once whatever turn built it.
    leaves = [o for o in objects.values() if isinstance(o, list) and o and o[0] == "leaf"]
    assert len(leaves) == len({str(o) for o in leaves}) >= 8


def test_maintenance_keeps_every_object_a_kept_run_reaches(sim: Any) -> None:
    if not hasattr(sim, "_query"):
        pytest.skip("ddir keeps every object, as it keeps every run")
    sim.maintain()
    sim.send(chat, "h1", "message", "e")
    sim.settle()
    assert sim.outcome(chat, "h1") == 10
    (asked,) = [m for (m,) in sim.observable(reply).calls()][-1:]
    assert len(asked) == 9 and asked[0] == {"role": "user", "content": "a"}
    unreachable = sim._query("SELECT count(*) FROM stale_objects")[0][0]
    stored = sim._query("SELECT count(DISTINCT oid) FROM objects")[0][0]
    assert stored > 0 and unreachable < stored
