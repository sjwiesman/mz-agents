"""What another build can change, without a database."""

from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, ReadCtx
from mz_workflows.sdk.source import digest
from mz_workflows_runtime.registration import registration, transition
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.upgrade import conflicts


class Order(BaseModel):
    id: str
    zone: str


class Rate(BaseModel):
    zone: str


class Wide(BaseModel):
    id: str
    zone: str
    note: str


def build(
    name: str = "one",
    *,
    row=Order,
    rates: bool = False,
    receipt: type = str,
    target: type = str,
    idempotent: bool = False,
    undo: bool = True,
    answer: type = int,
    version: str = "1",
    result: type = int,
    total: type = str,
    also: bool = False,
):
    app = App(name)
    orders = app.view("app.orders", "id", row)

    async def book(zone) -> str:
        raise AssertionError

    book.__annotations__ |= {"zone": target, "return": receipt}
    booked = app.action(key="self", idempotent=idempotent)(book)
    if undo:

        async def cancel(receipt) -> None:
            raise AssertionError

        cancel.__annotations__["receipt"] = receipt
        booked.undo(cancel)

    async def ask(zone: str):
        raise AssertionError

    ask.__annotations__["return"] = answer
    asked = app.observable(version=version)(ask)

    async def price(ctx: Ctx, zone: str):
        raise AssertionError

    price.__annotations__["return"] = result
    priced = app.compute(uses=[asked])(price)

    async def ship(ctx: Ctx, order):
        raise AssertionError

    ship.__annotations__ |= {"order": row, "return": total}
    app.workflow(over=orders, uses=[priced], maintain=[booked] if undo else (), commit=() if undo else [booked])(ship)
    if rates:
        app.view("app.rates", "zone", Rate)
    if also:

        @app.compute()
        async def extra(ctx: Ctx, zone: str) -> str:
            raise AssertionError

    return load(app.build_artifact())


@pytest.mark.parametrize(
    "change",
    [{}, {"also": True}, {"total": int}, {"answer": str, "version": "2"}, {"undo": False}],
    ids=["code", "a new function", "the result of a workflow", "a new version of an answer", "the undo"],
)
def test_what_can_change(change):
    assert conflicts([build()], build("two", **change)) == []


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"row": Wide}, "view app.orders: its key, columns or readiness changed"),
        ({"receipt": int}, "action book: its target, receipt"),
        ({"target": int}, "action book: its target, receipt"),
        ({"idempotent": True}, "action book: it became idempotent"),
        ({"answer": str}, "observable ask: its types changed"),
        ({"result": str}, "function price: the type of its result changed"),
    ],
)
def test_what_cannot_change(change, reason):
    [found] = conflicts([build()], build("two", **change))
    assert found.startswith(reason)


def test_every_earlier_build_counts():
    """The last one has no conflict, but an activation can go back to the first."""
    first, second, third = build(), build("two", undo=False), build("three", receipt=int)
    assert conflicts([third], build("four", receipt=int)) == []
    assert len(conflicts([first, second, third], build("four", receipt=int))) == 1


def test_a_transition_keeps_what_does_not_change():
    one, two = build(), build("two", also=True)
    old = list(registration(one, 30))
    new = list(registration(two, 30, [one]))
    changes = list(transition(old, new))
    kinds = {name for name, _ in changes}
    assert "active" in kinds and "bindings" not in kinds
    # Only the code rows, the active build and its names go away.
    gone = {(name, update.key) for name, update in changes if update.diff < 0}
    assert {key for name, key in gone if name == "code_builds"} == {"ask", "book", "price", "ship"}
    assert {(name, key) for name, key in gone if name != "code_builds"} == {
        ("active", ()),
        ("rows", ("@code", "price")),
        ("rows", ("@code", "ship")),
    }
    assert not list(transition(new, new))


def test_the_digest_follows_the_files_of_the_handlers(tmp_path, monkeypatch):
    source = """
from pydantic import BaseModel
from mz_workflows import App, Ctx

class Order(BaseModel):
    id: str

app = App("one")
orders = app.view("app.orders", "id", Order)

@app.workflow(over=orders)
async def ship(ctx: Ctx, order: Order) -> int:
    return NUMBER
"""
    found = []
    for i, number in enumerate(("1", "1", "2")):
        name = f"digested_{i}"
        (tmp_path / f"{name}.py").write_text(source.replace("NUMBER", number))
        monkeypatch.syspath_prepend(tmp_path)
        found.append(digest(__import__(name).app.bindings))
    assert found[0] == found[1] != found[2] and all(len(code) == 32 for code in found)

    # Code that came from nowhere cannot be told apart.
    app = App("one")
    source_view = app.view("app.orders", "id", Order)
    scope: dict[str, Any] = {"__name__": "nowhere", "Ctx": ReadCtx, "Order": Order}
    exec("async def ship(ctx: Ctx, order: Order) -> int: return 1", scope)
    app.workflow(over=source_view)(scope["ship"])
    assert digest(app.bindings) == ""
