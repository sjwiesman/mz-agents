"""The constraints of an annotation reach the artifact, and the worker enforces the same ones."""

import asyncio
from typing import Annotated, Any

import pytest
from google.protobuf.json_format import ParseDict
from pydantic import BaseModel, Field, NonNegativeInt, PositiveInt

from mz_workflows import App, Continue, Ctx, Iteration, Measured, Page, Proposal, ReadCtx, Saga
from mz_workflows_contracts import ContractError, decode_application, encode, loads, schema_pb2 as pb

POSITIVE = pb.Type(integer=pb.Integer(minimum=1))
NATURAL = pb.Type(integer=pb.Integer(minimum=0))
CODE = pb.Type(text=pb.Text(min_length=1, max_length=3))


class Order(BaseModel):
    id: str


class Batch(BaseModel):
    id: str
    orders: list[Order]


def exported(app: App, kind: str, name: str) -> Any:
    spec = decode_application(app.build_artifact())
    return next(item for item in getattr(spec, kind) if item.name == name)


def arguments(*items: pb.Type) -> pb.Type:
    return pb.Type(tuple=pb.Tuple(items=items))


def refuses(schema: pb.Schema, value: Any):
    with pytest.raises(ContractError):
        encode(schema, value)


def test_action():
    app = App("annotations")

    @app.action(key="self")
    async def positive(n: PositiveInt) -> Annotated[str, Field(min_length=1, max_length=3)]:
        return str(n)

    found = exported(app, "actions", "positive")
    assert (found.target.root, found.provider.receipt.root) == (POSITIVE, CODE)
    refuses(found.target, 0)
    refuses(found.provider.receipt, "")

    assert positive.identify("1") == (1, "1")
    assert positive.outcome(False).validate_json('"a"', strict=True) == "a"
    with pytest.raises(ValueError):
        positive.identify("0")
    with pytest.raises(ValueError):
        positive.outcome(False).validate_json('""', strict=True)


def test_action_with_the_same_constrained_type_twice():
    app = App("annotations")

    @app.action(key="self")
    async def positive(n: PositiveInt) -> PositiveInt:
        return n

    found = exported(app, "actions", "positive")
    assert (found.target.root, found.provider.receipt.root) == (POSITIVE, POSITIVE)


def test_handlers_match_without_constraints():
    app = App("annotations")

    @app.action(key="self")
    async def book(n: PositiveInt) -> Annotated[str, Field(min_length=1)]:
        return str(n)

    @book.undo
    async def cancel(receipt: str) -> None:
        pass

    # Pydantic compares two equal fields as different objects.
    @book.lookup()
    async def find(n: PositiveInt) -> Annotated[str, Field(min_length=1)]:
        return str(n)

    with pytest.raises(ValueError, match="compensator signature"):

        @book.compensate
        async def refund(receipt: int) -> None:
            pass


def test_allocation():
    app = App("annotations")

    @app.action(key="self")
    async def use(n: PositiveInt) -> int:
        return n

    with pytest.raises(ValueError, match="the same target"):

        @app.allocation(applied_by=use)
        def loose(n: int):
            yield from ()

    @app.allocation(applied_by=use)
    def reserve(n: PositiveInt):
        yield from ()

    assert exported(app, "actions", "reserve").target.root == POSITIVE
    with pytest.raises(ValueError):
        reserve.identify("0")


def test_observable():
    app = App("annotations")

    @app.observable()
    async def rate(code: Annotated[str, Field(min_length=1, max_length=3)], n: PositiveInt) -> NonNegativeInt:
        return n

    @app.observable()
    async def measured(n: int) -> Measured[PositiveInt]:
        return Measured(n, 1)

    found = exported(app, "observables", "rate")
    assert (found.args.root, found.result.root) == (arguments(CODE, POSITIVE), NATURAL)
    refuses(found.args, ["", 1])
    refuses(found.args, ["EUR", 0])
    refuses(found.result, -1)
    assert exported(app, "observables", "measured").result.root == POSITIVE

    assert rate.args.validate_json('["EUR",1]', strict=True) == ("EUR", 1)
    for raw in ('["",1]', '["EUR",0]'):
        with pytest.raises(ValueError):
            rate.args.validate_json(raw, strict=True)
    with pytest.raises(ValueError):
        rate.result.validate_json("-1", strict=True)


def test_compute():
    app = App("annotations")

    @app.compute()
    async def double(ctx: Ctx, n: PositiveInt) -> NonNegativeInt:
        return 2 * n

    found = exported(app, "functions", "double")
    assert (found.compute.args.root, found.result.root) == (arguments(POSITIVE), NATURAL)
    refuses(found.compute.args, [0])
    refuses(found.result, -1)

    assert double.arguments("[1]") == (1,)
    with pytest.raises(ValueError):
        double.arguments("[0]")
    with pytest.raises(ValueError):
        double.result.validate_json("-1", strict=True)


def test_loop():
    app = App("annotations")

    @app.loop()
    async def subtract(ctx: Ctx, i: int, left: NonNegativeInt, step: PositiveInt) -> Iteration[NonNegativeInt]:
        return Continue(left - step)

    settings = loads(exported(app, "functions", "subtract").settings)
    state, inputs = (ParseDict(settings[name], pb.Schema()) for name in ("state", "inputs"))
    assert (state.root, inputs.root) == (NATURAL, POSITIVE)
    refuses(state, -1)
    refuses(inputs, 0)

    async def step(left: str, by: str) -> Any:
        return await subtract.step.body(None, 0, left, by)

    assert asyncio.run(step("3", "1")) == (False, 1, "2")
    # The state, the inputs and the state that the step returns.
    for left, by in (("-1", "1"), ("3", "0"), ("0", "1")):
        with pytest.raises(ValueError):
            asyncio.run(step(left, by))


def test_decision():
    app = App("annotations")
    orders = app.view("app.orders", "id", Order)
    batches = app.view("app.batches", "id", Batch)

    @app.decision(over=orders)
    def inside(ctx: ReadCtx, order: Order) -> Proposal[PositiveInt]:
        return Proposal(1)

    @app.decision(over=orders)
    def outside(ctx: ReadCtx, order: Order) -> Annotated[Proposal[int], Field(ge=1)]:
        return Proposal(1)

    @app.decision(over=batches, page=Page(items="orders", key="id", limit=2))
    def each(ctx: ReadCtx, batch: Batch) -> Annotated[list[PositiveInt], Field(max_length=2)]:
        return [1 for _ in batch.orders]

    assert exported(app, "functions", "inside").result.root == POSITIVE
    assert exported(app, "functions", "outside").result.root == POSITIVE
    assert exported(app, "functions", "each").result.root == pb.Type(list=pb.List(item=POSITIVE, max_length=2))
    assert each.element is not None
    with pytest.raises(ValueError):
        each.element.validate_json("0", strict=True)


def test_saga():
    app = App("annotations")
    orders = app.view("app.orders", "id", Order)

    @app.action(key="self")
    async def charge(order: str) -> int:
        return 1

    @charge.compensate
    async def refund(receipt: int) -> None:
        pass

    @app.saga(over=orders, actions=[charge])
    async def sell(saga: Saga, order: Order) -> Annotated[int, Field(ge=1)]:
        return await saga.commit(charge, order.id)

    result = exported(app, "functions", "sell").result
    # A portable artifact carries the three variants without names of Python classes.
    assert not result.definitions
    tags = [
        field.type.literal.values[0]
        for variant in result.root.union.options
        for field in variant.record.fields
        if field.name == "status"
    ]
    assert sorted(tags) == ['"blocked"', '"compensated"', '"succeeded"']
    assert encode(result, {"status": "succeeded", "value": 1})
    refuses(result, {"status": "succeeded", "value": 0})
    with pytest.raises(ValueError):
        sell.result.validate_json('{"status":"succeeded","value":0}', strict=True)
