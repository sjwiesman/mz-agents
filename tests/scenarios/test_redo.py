"""Redo after undo: a body that declares an effect again after the engine undid it gets it done again,
under the effect's next issue. An effect the case itself undid with `ctx.undo()` stays undone."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectUndoneError, Workflow, action, view
from tests.scenarios.conftest import deciding, effect_states, sent, simulate

WAIT = timedelta(seconds=60)


class Grant(BaseModel):
    user: str


class Flag(BaseModel):
    n: int


flags = view("redo.flags", key="id", row=Flag)


@action("redo.revoke", key=("user",))
async def revoke(args: Grant, idempotency_key: str) -> None: ...


@action("redo.grant", key=("user",), undo=revoke)
async def grant(args: Grant, idempotency_key: str) -> None: ...


# Grants while the flag is 1, and declares nothing otherwise.
entitle = Workflow("redo.entitle")


@entitle.run
async def entitle_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    if ctx.get(flags, inp["user"]).n == 1:
        await ctx.act(grant, Grant(user=inp["user"]))
        return "granted"
    return "not granted"


# Grants, undoes the grant itself while the flag is 2, and declares it again while the flag is 3.
unwind = Workflow("redo.unwind")


@unwind.run
async def unwind_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    n = ctx.get(flags, inp["user"]).n
    try:
        await ctx.act(grant, Grant(user=inp["user"]))
    except EffectUndoneError:
        return "stays undone"
    if n == 2:
        await ctx.undo()
        return "undone"
    return "granted"


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, entitle, unwind, actions=[grant, revoke], views=[flags], time_scale=1800) as s:
        yield s


def test_declared_again_is_done_again(sim: Any) -> None:
    sim.table(flags).insert({"id": "u1", "n": 1})
    sim.start(entitle, "u1", {"user": "u1"})
    for n in (0, 1, 0, 1):
        sim.settle()
        sim.table(flags).update("u1", n=n)
    sim.settle()
    grants = sent(sim, grant)
    revokes = sent(sim, revoke)
    assert len(grants) == 3 and len(set(grants)) == 3
    assert len(revokes) == 2
    assert effect_states(sim, "redo.grant") == ["compensated", "compensated", "confirmed"]


def test_own_undo_is_not_redone(sim: Any) -> None:
    sim.table(flags).insert({"id": "u2", "n": 1})
    sim.start(unwind, "u2", {"user": "u2"})
    for n in (2, 3):
        sim.settle()
        sim.table(flags).update("u2", n=n)
    sim.settle()
    assert len([1 for args, _, ok in sim.action(grant).log if ok and args.user == "u2"]) == 1
    assert deciding(sim, unwind, "u2") == "stays undone"
