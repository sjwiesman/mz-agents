"""`update_args=`: an update is built from the new args and the result of the effect it replaces, so it can
address the object that effect made. Each update's result becomes the effect's, so a chain of updates and
the undo after it each see the latest one."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action, view
from tests.scenarios.conftest import effect_states, simulate


class Text(BaseModel):
    text: str


class Post(BaseModel):
    id: str
    text: str


class Posted(BaseModel):
    ts: str


class Edit(BaseModel):
    id: str
    ts: str
    text: str


def at(post: Post, posted: Posted) -> Edit:
    return Edit(id=post.id, ts=posted.ts, text=post.text)


@action("update_args.delete", key=("id",))
async def delete(args: Edit, idempotency_key: str) -> None: ...


@action("update_args.edit", key=("id",))
async def edit(args: Edit, idempotency_key: str) -> Posted:
    raise NotImplementedError  # Scripted by the simulation.


@action("update_args.post", key=("id",), undo=delete, undo_args=at, update=edit, update_args=at)
async def post(args: Post, idempotency_key: str) -> Posted:
    raise NotImplementedError  # Scripted by the simulation.


rows = view("update_args.rows", key="id", row=Text)
posts = Workflow("update_args.posts", cases=rows, grace=timedelta(0))


@posts.run
async def body(ctx: Ctx, row: Text) -> str:
    ctx.maintain(post, Post(id=ctx.key, text=row.text))
    return row.text


@pytest.fixture
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, posts, actions=[post, edit, delete], views=[rows]) as s:
        s.action(post).runs(lambda args, key: Posted(ts="t0"))
        s.action(edit).runs(lambda args, key: Posted(ts=f"{args.ts}+"))
        yield s


def succeeded(sim: Any, a: Any) -> list[Any]:
    return [args for args, _, ok in sim.action(a).log if ok]


def test_each_update_and_the_undo_see_the_latest_result(sim: Any) -> None:
    sim.cases(posts).insert({"id": "m1", "text": "one"})
    sim.settle()
    sim.cases(posts).update("m1", text="two")
    sim.settle()
    sim.cases(posts).update("m1", text="three")
    sim.settle()
    assert [(e.ts, e.text) for e in succeeded(sim, edit)] == [("t0", "two"), ("t0+", "three")]
    sim.cases(posts).delete("m1")
    sim.settle()
    assert [(e.ts, e.text) for e in succeeded(sim, delete)] == [("t0++", "three")]


def test_an_update_args_that_raises_fails_the_update_and_keeps_the_effect(sim: Any) -> None:
    sim.action(post).runs(lambda args, key: None)  # No handle: update_args cannot build the update.
    sim.cases(posts).insert({"id": "m2", "text": "one"})
    sim.settle()
    sim.cases(posts).update("m2", text="two")
    sim.settle()
    assert succeeded(sim, edit) == [] and succeeded(sim, delete) == []
    assert effect_states(sim, post.name) == ["confirmed", "failed"]
