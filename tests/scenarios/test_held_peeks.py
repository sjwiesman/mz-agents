"""A peek holds while its run continues (DD41), on both engines.

A run that continues the case's last run, because only what that run waited on arrived, gets the values
that run peeked in the same scope. A run caused by a premise change peeks afresh, and so does the first
peek of a key in a new iteration.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, observable, view
from tests.scenarios.conftest import simulate


class Row(BaseModel):
    state: str


class Note(BaseModel):
    text: str


rows = view("held.rows", key="id", row=Row)
notes = view("held.notes", key="id", row=Note)
offers = view("held.offers", key="id", row=Row)


@observable("held.ask", version="1")
async def ask(prompt: str) -> str:
    raise AssertionError("scripted in the test")


turn = Workflow("held.turn", cases=rows, grace=timedelta(0))


@turn.run
async def turn_body(ctx: Ctx, row: Row) -> str:
    note = ctx.rows(notes, fields=("text",)).peek(ctx.key)
    text = note.text if note else "none"
    first = await ctx.observe(ask, f"hop1 {text}")
    return await ctx.observe(ask, f"hop2 {text} {first}")


chat = Workflow("held.chat")


@chat.run
async def chat_body(ctx: Ctx, key: str) -> list[str]:
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for t in turns:
        note = ctx.rows(notes, fields=("text",)).peek(key)
        reply = await ctx.observe(ask, f"turn{t.index} {note.text if note else 'none'}")
        t.state = [*t.state, reply]
    return turns.state


offer = Workflow("held.offer", cases=offers, grace=timedelta(0))


@offer.run
async def offer_body(ctx: Ctx, row: Row) -> list[str]:
    note = ctx.rows(notes, fields=("text",)).peek(ctx.key)
    proposal = await ctx.observe(ask, f"offer {note.text if note else 'none'}")
    decision = await ctx.approval("offer", show=proposal, queue="held")
    return [proposal, decision.outcome]


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, turn, chat, offer, views=[rows, notes, offers], observables=[ask]) as s:
        yield s


class Gate:
    """An `ask` body that answers `a:<prompt>`, holding the answer to `on` until the test releases it, so the
    test can change data while that call is in flight. The test thread writes: a write from inside the body
    would wait on the loop the body runs on."""

    def __init__(self, on: str) -> None:
        self.on = on
        self.reached, self.go = threading.Event(), threading.Event()

    async def __call__(self, prompt: str) -> str:
        if prompt == self.on and not self.go.is_set():
            self.reached.set()
            while not self.go.is_set():
                await asyncio.sleep(0.01)
        return f"a:{prompt}"

    def during(self, sim: Any, change: Callable[[], None]) -> None:
        """Waits for the call to `on`, makes `change` while it is in flight, then lets it answer and settles."""
        assert self.reached.wait(30), f"{self.on!r} was never asked"
        change()
        self.go.set()
        sim.settle()


def asked(sim: Any, prefix: str) -> list[str]:
    return [p for (p,) in sim.observable(ask).calls() if p.split(" ")[0].startswith(prefix)]


def test_a_peek_holds_while_the_turn_waits_on_its_calls(sim: Any) -> None:
    """The note changes while hop 1 is being answered. The run after the answer holds the peek, so hop 1's
    request is the one answered and the turn finishes in two calls."""
    sim.table(notes).insert({"id": "t1", "text": "old"})
    gate = Gate("hop1 old")
    sim.observable(ask).returns(gate)
    sim.cases(turn).insert({"id": "t1", "state": "a"})
    gate.during(sim, lambda: sim.table(notes).update("t1", text="new"))
    assert [p for p in asked(sim, "hop") if "old" in p or "new" in p] == ["hop1 old", "hop2 old a:hop1 old"]
    assert sim.outcome(turn, "t1") == "a:hop2 old a:hop1 old"
    assert [(p[2].split("/")[-1], p[3]) for p in sim.peeked(turn) if p[1] == "t1"] == [("text", True)]


def test_a_premise_change_peeks_afresh(sim: Any) -> None:
    """A change to the row the case is about runs the case for a reason of its own: it peeks the note as
    it is now and asks again."""
    sim.table(notes).insert({"id": "t2", "text": "old"})
    gate = Gate("hop1 old")
    sim.observable(ask).returns(gate)
    sim.cases(turn).insert({"id": "t2", "state": "a"})
    gate.during(sim, lambda: sim.table(notes).update("t2", text="new"))
    sim.cases(turn).update("t2", state="b")
    sim.settle()
    assert sim.outcome(turn, "t2") == "a:hop2 new a:hop1 new"


def test_each_iteration_peeks_afresh(sim: Any) -> None:
    """Two messages are queued. Turn 0 holds the note it peeked while its call is answered; turn 1, reached
    in a run that continues turn 0's, peeks the note as it is now."""
    sim.table(notes).insert({"id": "c1", "text": "old"})
    gate = Gate("turn0 old")
    sim.observable(ask).returns(gate)
    sim.start(chat, "c1", "c1")
    sim.send(chat, "c1", "message", {"text": "hi"})
    sim.send(chat, "c1", "message", {"text": "again"})
    gate.during(sim, lambda: sim.table(notes).update("c1", text="new"))
    assert asked(sim, "turn") == ["turn0 old", "turn1 new"]
    assert sim.outcome(chat, "c1") == ["a:turn0 old", "a:turn1 new"]


def test_an_approval_given_on_a_held_peek_is_not_asked_again(sim: Any) -> None:
    """The note changes while the reviewer decides. The run after the approval holds the note, so the model
    is not asked again, the offer the reviewer approved is the one decided, and nobody is asked twice."""
    sim.table(notes).insert({"id": "o1", "text": "old"})
    sim.observable(ask).returns(lambda prompt: f"a:{prompt}")
    sim.cases(offer).insert({"id": "o1", "state": "a"})
    sim.settle()
    [request] = sim.approvals("held")
    sim.table(notes).update("o1", text="new")
    sim.settle()
    sim.respond(request, "approved")
    sim.settle()
    assert sim.outcome(offer, "o1") == ["a:offer old", "approved"]
    assert sim.approvals("held") == []
    assert asked(sim, "offer") == ["offer old"]


def test_a_message_for_a_later_turn_leaves_the_open_turns_peeks_held(sim: Any) -> None:
    """While turn 0 is answered, the next message arrives and the note changes. The message changes the
    body's read of the events, which is no premise of turn 0, so turn 0 holds its peek and is asked once;
    turn 1 peeks the note as it is now."""
    sim.table(notes).insert({"id": "c2", "text": "old"})
    gate = Gate("turn0 old")
    sim.observable(ask).returns(gate)
    sim.start(chat, "c2", "c2")
    sim.send(chat, "c2", "message", {"text": "hi"})

    def change() -> None:
        sim.table(notes).update("c2", text="new")
        sim.send(chat, "c2", "message", {"text": "again"})

    gate.during(sim, change)
    assert sim.outcome(chat, "c2") == ["a:turn0 old", "a:turn1 new"]
    assert "turn0 new" not in [p for (p,) in sim.observable(ask).calls()]
