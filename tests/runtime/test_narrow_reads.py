"""The invoker's narrow reads return what the case-wide queries they replace return.

A conversation with peeks, timers and commits runs on the engine, and then, for every case, the newest run,
the deadlines and the sealed scopes the invoker reads are compared with the same facts read case-wide."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, NotIdempotent, Workflow, action, observable, view
from mz_workflows.protocol.keys import after_key, deadline_key
from mz_workflows.runtime.invoker import TIMER, _enclosing, _previous, _sealed_among, deadlines
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Note(BaseModel):
    id: str
    text: str


class Sent(BaseModel):
    case: str
    turn: int


notes = view("narrow.notes", key="id", row=Note)


@observable("narrow.ask", version="1")
async def ask(prompt: str) -> str:
    raise AssertionError("scripted in the test")


@action("narrow.send", key=("case", "turn"), idempotency=NotIdempotent())
async def send(args: Sent, idempotency_key: str) -> None:
    return None


chat = Workflow("narrow.chat")


@chat.run
async def converse(ctx: Ctx, _: dict) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=0)
    async for t in turns:
        note = ctx.rows(notes, fields=("text",)).peek(ctx.key)
        await ctx.sleep(timedelta(milliseconds=1), name="pause")
        await ctx.observe(ask, f"{t.item} {note.text if note else ''}")
        ctx.commit(send, Sent(case=ctx.key, turn=t.index))
        t.state = t.state + 1
    return turns.state


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(chat, actions=[send], observables=[ask], views=[notes]) as s:
        s.observable(ask).returns(lambda prompt: f"re: {prompt}")
        for case in ("a", "b"):
            s.start(chat, case, {})
        s.settle()
        for case in ("a", "b"):
            s.table(notes).insert(Note(id=case, text="first"))
        for i in range(4):
            for case in ("a", "b"):
                s.send(chat, case, "message", f"m{i}")
            s.settle()
        yield s


def _old_previous(sim: Simulation, case: str) -> tuple[Any, ...] | None:
    rows = sim._query(
        "SELECT run_id, version, status, suspended_on::text FROM runs WHERE workflow = %s AND case_id = %s "
        "ORDER BY version DESC, run_id DESC LIMIT 1",
        [chat.name, case],
    )
    return rows[0] if rows else None


def test_newest_run_and_its_intents(sim: Simulation) -> None:
    async def check() -> None:
        async with await psycopg.AsyncConnection.connect(sim.url, autocommit=True) as conn:
            await conn.execute("SET search_path = agents, public")
            for case in ("a", "b", "missing"):
                old = _old_previous(sim, case)
                prev = await _previous(conn, chat.name, case)
                if old is None:
                    assert prev is None
                    continue
                assert prev is not None
                assert (prev.run_id, prev.version, prev.status) == old[:3]
                intents = sim._query(
                    "SELECT kind, key, ref, ready_at::text, scope FROM intents WHERE run_id = %s", [old[0]]
                )
                assert sorted(prev.reads) == sorted(k for kind, k, *_ in intents if kind in ("read", "peek"))
                assert prev.peeks == any(kind == "peek" for kind, *_ in intents)
                assert sorted(prev.ended) == sorted(s for kind, _, _, _, s in intents if kind == "scope")
                assert prev.ready == {r: int(t) for kind, _, r, t, _ in intents if kind == "effect" and t is not None}

    asyncio.run(check())


def test_deadlines_and_sealed_scopes(sim: Simulation) -> None:
    async def check() -> None:
        async with await psycopg.AsyncConnection.connect(sim.url, autocommit=True) as conn:
            await conn.execute("SET search_path = agents, public")
            for case in ("a", "b"):
                seals = sim._query(
                    "SELECT scope, state, fire_at::text FROM seal_state WHERE workflow = %s AND case_id = %s",
                    [chat.name, case],
                )
                timers = sim._query(
                    "SELECT scope, fire_at::text FROM timer_seals WHERE workflow = %s AND case_id = %s",
                    [chat.name, case],
                )
                assert sorted(timers) == sorted((s, f) for s, _, f in seals if s.startswith(TIMER))
                assert timers, "the workload reaches timers"
                # Each deadline by its exact internal key, and none for a timer the case never reached.
                keys = [deadline_key(s.removeprefix(TIMER)) for s, _ in timers]
                never = deadline_key(after_key(chat.name, case, "never"))
                found = await deadlines(conn, [*keys, never])
                assert found == {deadline_key(s.removeprefix(TIMER)): f for s, f in timers}
                scopes = [s for s, _, _ in seals if not s.startswith(TIMER)]
                wanted = _enclosing([*scopes, "each:turns:99", None])
                sealed = await _sealed_among(conn, chat.name, case, wanted)
                assert sealed == {s for s, state, _ in seals if state == "sealed" and s in wanted}
                assert sealed, "the workload seals iterations"

    asyncio.run(check())


def test_enclosing_names_every_ancestor() -> None:
    assert _enclosing(["a/b/c", None, "a/d"]) == ["a", "a/b", "a/b/c", "a/d"]
