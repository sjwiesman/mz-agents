"""Redo after undo: a body that maintains an effect again after the engine undid it gets it done again,
under the effect's next issue. An effect the case itself undid with `ctx.undo()` stays undone. And a commit
is never redone: it is once for its obligation, whose scope `once_per` names, across a row's stays by
default."""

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
    if ctx.rows(flags)[inp["user"]].n == 1:
        await ctx.maintain(grant, Grant(user=inp["user"]))
        return "granted"
    return "not granted"


# Grants, undoes the grant itself while the flag is 2, and declares it again while the flag is 3.
unwind = Workflow("redo.unwind")


@unwind.run
async def unwind_body(ctx: Ctx, inp: dict) -> str:
    n = ctx.rows(flags)[inp["user"]].n
    try:
        await ctx.maintain(grant, Grant(user=inp["user"]))
    except EffectUndoneError:
        return "stays undone"
    if n == 2:
        await ctx.undo()
        return "undone"
    return "granted"


class Member(BaseModel):
    text: str


class Mail(BaseModel):
    id: str
    text: str


@action("redo.mail", key=("id",))
async def mail(args: Mail, idempotency_key: str) -> None: ...


by_row = view("redo.by_row", key="id", row=Member)
by_case = view("redo.by_case", key="id", row=Member)
held = view("redo.held", key="id", row=Member)

# Commits a welcome mail once for the row, across its stays.
welcome_row = Workflow("redo.welcome_row", cases=by_row, grace=timedelta(0))


@welcome_row.run
async def welcome_row_body(ctx: Ctx, m: Member) -> str:
    ctx.commit(mail, Mail(id=ctx.key, text=m.text))
    return "welcomed"


# Commits a welcome mail once for each stay of the row.
welcome_case = Workflow("redo.welcome_case", cases=by_case, grace=timedelta(0))


@welcome_case.run
async def welcome_case_body(ctx: Ctx, m: Member) -> str:
    ctx.commit(mail, Mail(id=ctx.key, text=m.text), once_per="case")
    return "welcomed"


# Maintains a grant, and commits it once the row says "keep": the commit converts the maintained grant.
keeper = Workflow("redo.keeper", cases=held, grace=timedelta(0))


@keeper.run
async def keeper_body(ctx: Ctx, m: Member) -> str:
    if m.text == "keep":
        ctx.commit(grant, Grant(user=ctx.key))
        return "kept"
    ctx.maintain(grant, Grant(user=ctx.key))
    return "held"


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(
        engine,
        entitle,
        unwind,
        welcome_row,
        welcome_case,
        keeper,
        actions=[grant, revoke, mail],
        views=[flags, by_row, by_case, held],
        time_scale=1800,
    ) as s:
        yield s


def mails(sim: Any, key: str) -> int:
    return len([1 for args, _, ok in sim.action(mail).log if ok and args.id == key])


def leave_and_return(sim: Any, workflow: Any, key: str, text: str) -> None:
    sim.cases(workflow).delete(key)
    sim.settle()
    sim.cases(workflow).insert({"id": key, "text": text})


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


def test_a_returning_row_commits_once_per_row_by_default(sim: Any) -> None:
    sim.cases(welcome_row).insert({"id": "r1", "text": "hi"})
    sim.settle()
    assert mails(sim, "r1") == 1
    leave_and_return(sim, welcome_row, "r1", "hi")
    sim.settle()
    assert mails(sim, "r1") == 1  # The returning stay finds the commit made.
    leave_and_return(sim, welcome_row, "r1", "bye")
    with pytest.raises(AssertionError, match="other args"):  # Nothing sent; the notice names the new args.
        sim.settle()
    assert mails(sim, "r1") == 1
    sim.cases(welcome_row).delete("r1")
    sim.settle()


def test_once_per_case_commits_again_for_each_stay(sim: Any) -> None:
    sim.cases(welcome_case).insert({"id": "c1", "text": "hi"})
    sim.settle()
    leave_and_return(sim, welcome_case, "c1", "hi")
    sim.settle()
    assert mails(sim, "c1") == 2


def test_a_converted_effect_is_not_redone_by_the_next_stay(sim: Any) -> None:
    sim.cases(keeper).insert({"id": "k1", "text": "hold"})
    sim.settle()
    sim.cases(keeper).update("k1", text="keep")
    sim.settle()
    leave_and_return(sim, keeper, "k1", "keep")
    sim.settle()
    grants = [1 for args, _, ok in sim.action(grant).log if ok and args.user == "k1"]
    revokes = [1 for args, _, ok in sim.action(revoke).log if ok and args.user == "k1"]
    assert (len(grants), len(revokes)) == (1, 0)
