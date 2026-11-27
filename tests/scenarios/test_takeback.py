"""Commitments, updates, undos and ended effects, on both engines: the cases of E3, E5 and E7 that the
formal model found the engines getting wrong.

An effect is taken back once: by its undo or by an update, never both. A commitment is the `commitments`
table: recorded when the gate admits a commit, kept across a restart, and never made by a run that does
not stand. An ended effect that an admission of its key passed claims its key no more, whatever its case
declares after.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action, view
from tests.scenarios.conftest import simulate

WAIT = 30.0  # Seconds a test waits for a blocked body to be entered.
QUIET = 1.0  # Seconds a test leaves the engine to act while a body is blocked.


class Gate:
    """Blocks the bodies that pass through it until `open` is set. `entered` is set once one has."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.open = threading.Event()

    async def wait(self) -> None:
        self.entered.set()
        while not self.open.is_set():
            await asyncio.sleep(0.005)

    def wait_entered(self) -> None:
        assert self.entered.wait(WAIT), "no body reached the gate"


class Assign(BaseModel):
    target: str
    tier: str


class Mark(BaseModel):
    state: str
    target: str


class Line(BaseModel):
    state: str
    target: str
    text: str


class Order(BaseModel):
    id: str


class Tier(BaseModel):
    id: str
    tier: str


class Note(BaseModel):
    id: str
    text: str


tiers = view("tb.tiers", key="id", row=Assign)
holds = view("tb.holds", key="id", row=Mark)
converts = view("tb.converts", key="id", row=Mark)
commits = view("tb.commits", key="id", row=Mark)
lines = view("tb.lines", key="id", row=Line)
kid_tiers = view("tb.kid_tiers", key="id", row=Assign)
parent_rows = view("tb.parent_rows", key="id", row=Mark)


@action("tb.unset", key=("id",))
async def unset(args: Tier, idempotency_key: str) -> None: ...


@action("tb.edit", key=("id",))
async def edit(args: Tier, idempotency_key: str) -> None: ...


@action("tb.set", key=("id",), undo=unset, update=edit)
async def set_tier(args: Tier, idempotency_key: str) -> None: ...


@action("tb.release", key=("id",))
async def release(args: Order, idempotency_key: str) -> None: ...


@action("tb.hold", key=("id",), undo=release)
async def hold(args: Order, idempotency_key: str) -> None: ...


@action("tb.note", key=("id",))
async def note(args: Note, idempotency_key: str) -> None: ...


# Maintains the row's tier on the row's target. Rows of one target share its business key.
tiered = Workflow("tb.tiered", cases=tiers, grace=timedelta(0))


@tiered.run
async def tiered_body(ctx: Ctx, row: Assign) -> str:
    ctx.maintain(set_tier, Tier(id=row.target, tier=row.tier))
    return row.tier


# Maintains a hold on the row's target while "on".
holder = Workflow("tb.holder", cases=holds, grace=timedelta(0))


@holder.run
async def holder_body(ctx: Ctx, row: Mark) -> str:
    if row.state == "on":
        ctx.maintain(hold, Order(id=row.target))
    return row.state


# Commits the hold on the row's target that another case maintains, while "commit". The body waits at
# `CONVERT_GATE` when one is set, so a test can change the row before the run is recorded.
converter = Workflow("tb.converter", cases=converts, grace=timedelta(0))
CONVERT_GATE: Gate | None = None


@converter.run
async def converter_body(ctx: Ctx, row: Mark) -> str:
    if row.state == "commit":
        ctx.maintain(hold, Order(id=row.target))
        ctx.commit(hold, Order(id=row.target))
        if CONVERT_GATE is not None:
            await CONVERT_GATE.wait()
    return row.state


# Commits a hold on the row's target while "on".
committer = Workflow("tb.committer", cases=commits, grace=timedelta(0))


@committer.run
async def committer_body(ctx: Ctx, row: Mark) -> str:
    if row.state == "on":
        await ctx.commit(hold, Order(id=row.target))
    return row.state


# Commits a note with the row's text on the row's target while "on".
noter = Workflow("tb.noter", cases=lines, grace=timedelta(0))


@noter.run
async def noter_body(ctx: Ctx, row: Line) -> str:
    if row.state == "on":
        await ctx.commit(note, Note(id=row.target, text=row.text))
    return row.state


# A child that maintains its row's tier on its row's target, and a parent that ends once its own row says
# "done", without waiting for the child.
kid = Workflow("tb.kid")


@kid.run
async def kid_body(ctx: Ctx, inp: dict) -> str:
    row = ctx.rows(kid_tiers)[ctx.key]
    ctx.maintain(set_tier, Tier(id=row.target, tier=row.tier))
    return row.tier


parent = Workflow("tb.parent", children=[kid])


@parent.run
async def parent_body(ctx: Ctx, inp: dict) -> str:
    await ctx.first(
        ctx.child(kid, ctx.key, {}),
        ctx.rows(parent_rows).until(ctx.key, lambda r: r.state == "done"),
        name="child_or_done",
    )
    return ctx.end("ended")


WORKFLOWS = [tiered, holder, converter, committer, noter, kid, parent]
VIEWS = [tiers, holds, converts, commits, lines, kid_tiers, parent_rows]
ACTIONS = [set_tier, unset, edit, hold, release, note]


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, *WORKFLOWS, actions=ACTIONS, views=VIEWS) as s:
        yield s


def sent(sim: Any, a: Any, target: str) -> list[Any]:
    """The args of each successful call of `a` on `target`, in order."""
    return [args for args, _, ok in sim.action(a).log if ok and args.id == target]


def test_an_undo_in_flight_is_not_updated(sim: Any) -> None:
    """UU: while the undo of an orphan is in flight, another version of its key waits for the undo and is
    then done plainly. It is not an update of the orphan."""
    gate = Gate()
    sim.action(unset).runs(lambda args, key: gate.wait())
    try:
        sim.cases(tiered).insert({"id": "uu1", "target": "x-uu", "tier": "gold"})
        sim.settle()
        sim.cases(tiered).delete("uu1")
        gate.wait_entered()
        sim.cases(tiered).insert({"id": "uu2", "target": "x-uu", "tier": "silver"})
        time.sleep(QUIET)
        assert sent(sim, edit, "x-uu") == []
    finally:
        gate.open.set()
        sim.action(unset).succeeds()
    sim.settle()
    assert [a.tier for a in sent(sim, set_tier, "x-uu")] == ["gold", "silver"]
    assert [a.tier for a in sent(sim, unset, "x-uu")] == ["gold"]
    assert sent(sim, edit, "x-uu") == []


def test_an_orphan_an_admitted_update_replaces_gets_no_undo(sim: Any) -> None:
    """UA: once an update of an orphan is admitted, the orphan gets no undo, even after the case that
    declared the update drops it. The update compensates the orphan, and the update is undone."""
    gate = Gate()
    sim.action(edit).runs(lambda args, key: gate.wait())
    try:
        sim.cases(tiered).insert({"id": "ua1", "target": "x-ua", "tier": "gold"})
        sim.settle()
        sim.cases(tiered).insert({"id": "ua2", "target": "x-ua", "tier": "silver"})
        sim.settle()
        sim.cases(tiered).delete("ua1")
        gate.wait_entered()
        sim.cases(tiered).delete("ua2")
        time.sleep(QUIET)
        assert sent(sim, unset, "x-ua") == []
    finally:
        gate.open.set()
        sim.action(edit).succeeds()
    sim.settle()
    assert [a.tier for a in sent(sim, edit, "x-ua")] == ["silver"]
    assert [a.tier for a in sent(sim, unset, "x-ua")] == ["silver"]


def test_a_conversion_by_a_run_recorded_rolled_back_commits_nothing(sim: Any) -> None:
    """CS: a run that commits a maintained effect, recorded after what it read changed, never stands. The
    effect is not committed, and is undone when no case maintains it."""
    global CONVERT_GATE
    gate = CONVERT_GATE = Gate()
    try:
        sim.cases(holder).insert({"id": "cs1", "state": "on", "target": "x-cs"})
        sim.settle()
        sim.cases(converter).insert({"id": "cs2", "state": "commit", "target": "x-cs"})
        gate.wait_entered()
        sim.cases(converter).update("cs2", state="idle")
    finally:
        gate.open.set()
        CONVERT_GATE = None
    sim.settle()
    sim.cases(holder).delete("cs1")
    sim.settle()
    assert len(sent(sim, hold, "x-cs")) == 1
    assert len(sent(sim, release, "x-cs")) == 1


def test_a_commit_recorded_at_admission_survives_its_run(sim: Any) -> None:
    """CA: a commit is recorded when the gate admits it. A later run that no longer declares it, a
    restart and the row leaving take nothing back."""
    sim.cases(committer).insert({"id": "ca1", "state": "on", "target": "x-ca"})
    sim.settle()
    sim.cases(committer).update("ca1", state="off")
    sim.settle()
    sim.restart()
    sim.settle()
    sim.cases(committer).delete("ca1")
    sim.settle()
    assert len(sent(sim, hold, "x-ca")) == 1
    assert sent(sim, release, "x-ca") == []


def test_an_ended_effect_declared_again_claims_no_key(sim: Any) -> None:
    """ES: a committed note no case declares has ended, and the admission of another note of its key
    records it. Its case declaring it again does not give it the key back."""
    sim.cases(noter).insert({"id": "es1", "state": "on", "target": "x-es", "text": "first"})
    sim.settle()
    sim.cases(noter).update("es1", state="off")
    sim.settle()
    sim.cases(noter).insert({"id": "es2", "state": "on", "target": "x-es", "text": "second"})
    sim.settle()
    sim.cases(noter).update("es1", state="on")
    sim.settle()
    sim.cases(noter).update("es2", state="off")
    sim.settle()
    sim.cases(noter).insert({"id": "es3", "state": "on", "target": "x-es", "text": "third"})
    sim.settle()
    assert [a.text for a in sent(sim, note, "x-es")] == ["first", "second", "third"]


def test_a_finished_parent_keeps_only_what_its_child_still_declares(sim: Any) -> None:
    """KP, KL: a finished parent keeps what its child's newest done run declares. A version the child
    withdraws is not kept: the version it declares instead updates it."""
    sim.table(kid_tiers).insert({"id": "kl1", "target": "x-kl", "tier": "gold"})
    sim.start(parent, "kl1")
    sim.settle()
    sim.table(parent_rows).insert({"id": "kl1", "state": "done", "target": "x-kl"})
    sim.settle()
    assert sim.result(parent, "kl1").output == "ended"
    sim.table(kid_tiers).update("kl1", tier="silver")
    sim.settle()
    assert [a.tier for a in sent(sim, set_tier, "x-kl")] == ["gold"]
    assert [a.tier for a in sent(sim, edit, "x-kl")] == ["silver"]
    assert sent(sim, unset, "x-kl") == []
