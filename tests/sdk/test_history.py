"""History: a persistent sequence whose ID depends on its contents alone."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given, strategies as st

from mz_workflows.protocol.objects import Ref, object_id, to_wire
from mz_workflows.sdk import Ctx, Workflow, observable
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.history import History
from mz_workflows.sdk.jsonable import to_json
from mz_workflows.testing_local import run_step

values = st.lists(st.one_of(st.integers(), st.text(max_size=3), st.none()), max_size=40)


@given(values, st.data())
def test_a_history_is_its_values_however_it_was_built(items: list[Any], data: st.DataObject) -> None:
    cut = data.draw(st.integers(0, len(items)))
    built = History(items[:cut]).extend(items[cut:])
    one_by_one = History()
    for v in items:
        one_by_one = one_by_one.append(v)
    for h in (built, one_by_one):
        assert h.materialize() == list(h) == items and len(h) == len(items)
        assert h.oid == History(items).oid
    n = data.draw(st.integers(0, len(items) + 2))
    assert built.tail(n) == items[max(0, len(items) - n) :]
    if items:
        i = data.draw(st.integers(-len(items), len(items) - 1))
        assert built[i] == items[i]


@given(values, values)
def test_different_contents_have_different_ids(a: list[Any], b: list[Any]) -> None:
    assert (History(a).oid == History(b).oid) == (a == b)


def test_appending_leaves_the_history_it_grew_from_unchanged() -> None:
    base = History([1, 2, 3])
    grown = base.append(4)
    assert list(base) == [1, 2, 3] and list(grown) == [1, 2, 3, 4]
    assert base.oid == History([1, 2, 3]).oid


def test_objects_are_the_history_closed_under_refs() -> None:
    h = History(range(5))
    objects = h.objects()
    assert all(object_id(obj) == oid for oid, obj in objects.items())
    refs = {v.oid for obj in objects.values() for v in obj[2 if obj[0] == "history" else 1 :] if isinstance(v, Ref)}
    refs |= {r.oid for obj in objects.values() if obj[0] == "history" for r in obj[2]}
    assert refs <= set(objects)
    # Five values are a tree of four and a tree of one: three nodes, five leaves and the root.
    assert len(objects) == 9


def test_an_index_out_of_range_raises() -> None:
    with pytest.raises(IndexError):
        History([1])[1]


def test_a_loaded_history_reads_only_the_objects_it_visits() -> None:
    built = History(range(37))
    store = {oid: to_wire(obj) for oid, obj in built.objects().items()}
    read: list[str] = []

    def load(oid: str) -> Any:
        read.append(oid)
        return store[oid]

    loaded = History.load(built.oid, load)
    assert read == [] and loaded.oid == built.oid and loaded.objects() == {}  # Its ID needs nothing.
    assert len(loaded) == 37 and read == [built.oid]
    grown = loaded.append(37)
    assert read == [built.oid]  # Appending needs the root alone.
    assert grown.oid == History(range(38)).oid
    assert set(grown.objects()) - set(store) == set(History(range(38)).objects()) - set(store)
    assert loaded[-1] == 36 and len(read) < 10  # One path down the last tree.
    assert loaded.materialize() == list(range(37))


def test_take_shares_every_whole_tree() -> None:
    for n in range(40):
        built = History(range(n))
        store = {oid: to_wire(obj) for oid, obj in built.objects().items()}
        loaded = History.load(built.oid, store.__getitem__)
        for k in range(n + 2):
            prefix = loaded.take(k)
            assert prefix == History(range(min(k, n))) and prefix.materialize() == list(range(min(k, n)))
            assert set(prefix.objects()) == {prefix.oid}  # Only the new root is built.


def test_a_loaded_history_refuses_an_object_that_is_not_its_id() -> None:
    built = History([1, 2])
    store = {oid: to_wire(obj) for oid, obj in built.objects().items()}
    leaf = next(oid for oid, obj in built.objects().items() if obj == ["leaf", 1])
    store[leaf] = ["leaf", 3]
    with pytest.raises(ValueError, match="not the history node"):
        History.load(built.oid, store.__getitem__).materialize()


chat = Workflow("history.chat")


@observable("history.model", version="1")
async def reply(messages: list[dict[str, Any]]) -> str:
    raise AssertionError("scripted")


@chat.run
async def chat_body(ctx: Ctx, _: Any) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=History())
    async for t in turns:
        asked = t.state.append({"role": "user", "content": t.item})
        answer = await ctx.observe(reply, asked)
        t.state = asked.append({"role": "assistant", "content": answer})
    return len(turns.state)


def test_a_workflow_keeps_a_history_as_objects_and_an_observable_gets_its_values() -> None:
    seen: list[list[dict[str, Any]]] = []

    def answer(messages: list[dict[str, Any]]) -> str:
        seen.append(messages)
        return f"re {messages[-1]['content']}"

    run = run_step(chat, {}, events={"message": ["a", "b", "c"]}, answers={reply: answer})
    assert run.status == "done" and run.output == 6
    assert [len(m) for m in seen] == [1, 3, 5]
    assert seen[-1][-2:] == [{"role": "assistant", "content": "re b"}, {"role": "user", "content": "c"}]


def test_a_mapping_shaped_like_a_reference_is_refused() -> None:
    with pytest.raises(UsageError, match="object reference"):
        to_json({"$ref": "x"})


def test_reading_a_whole_history_asks_for_a_level_at_a_time() -> None:
    """A loader that lacks objects raises NeedKeys; reading every value asks for all of a level at once, so
    a history of n values is loaded in about log n fetches."""
    from mz_workflows.sdk.errors import NeedKeys

    built = History(range(64))
    store = {oid: to_wire(obj) for oid, obj in built.objects().items()}
    known = {built.oid}

    def load(oid: str) -> Any:
        if oid not in known:
            raise NeedKeys([oid])
        return store[oid]

    loaded = History.load(built.oid, load)
    fetches = 0
    while True:
        try:
            assert loaded.materialize() == list(range(64))
            break
        except NeedKeys as e:
            fetches += 1
            known |= set(e.keys)
    assert fetches == 7  # Six levels of nodes under the one tree, and its leaves.
