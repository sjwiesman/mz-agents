"""Deployment and evidence contracts for fixed-unit allocation actions."""

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Saga
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.app import encode


class Limit(BaseModel):
    units: int
    label: str


def test_limits_and_demands():
    app = App("shop")
    inventory = app.view("app.items", "sku", Limit)
    with pytest.raises(ValueError, match="integer"):
        app.capacity(over=inventory, limit="label")
    other = App("shop")
    with pytest.raises(ValueError, match="unknown"):
        other.capacity(over=inventory, limit="units")
    stock = app.capacity(over=inventory, limit="units")
    assert stock is app.capacity(over=inventory, limit="units")
    foreign = other.capacity(over=other.view("app.items", "sku", Limit), limit="units")
    for key, units in [("", 1), ("a", True), ("a", 0), ("a", -1), ("a", 2**63)]:
        with pytest.raises(ValueError):
            stock.consume(key, units)

    @app.allocation(key=str)
    def request(n: int):
        if n == 1:
            yield foreign.consume("a", 1)
        if n > 1:
            yield stock.consume("a", n)
            yield stock.consume("a", n)

    with pytest.raises(ValueError, match="empty"):
        app.demands(request, "0")
    with pytest.raises(ValueError, match="registered"):
        app.demands(request, "1")
    with pytest.raises(ValueError, match="bigint"):
        app.demands(request, str(2**62))
    assert app.demands(request, "2") == {(stock.prefix, "a"): 4}
    with pytest.raises(ValueError):
        request.undo(lambda _: None)


def test_local_grants_and_guard_coverage():
    app = App("guards")
    source = app.view("app.inventory", "id", Limit)
    stock = app.capacity(over=source, limit="units")

    quoted = []

    @app.allocation(key=lambda item: item.label)
    def hold(item: Limit):
        quoted.append(item.units)
        yield stock.consume("warehouse", item.units)

    @app.workflow(over=source, maintain=[hold])
    async def take(ctx: Ctx, row: Limit) -> Limit:
        return await ctx.maintain(hold, row)

    @app.observable(ttl_ms=100)
    async def quote(item: str) -> int:
        return 1

    @app.compute(observes=[quote])
    async def cost(ctx: Ctx, key: str) -> int:
        return await ctx.observe(quote, key)

    async def decide(ctx: Ctx, row: Limit) -> Limit:
        return await ctx.commit(hold, row)

    with pytest.raises(ValueError, match="direct view"):
        app.workflow(over=source, commit=[hold], reads=[take])(decide)
    with pytest.raises(ValueError, match="expiring"):
        app.workflow(over=source, commit=[hold], calls=[cost])(decide)

    ledger = Ledger(app, pb.Invoke(owner="take:A", fn="take"))
    target = encode(hold.payload, Limit(label="A", units=4))
    req = pb.Declaration(action="hold", kind="maintain", payload=target)
    declaration = ledger.bind(take, req)
    assert declaration.allocation == (stock.consume("warehouse", 4),)
    # A fetched declaration and its later trace share one validated quote.
    same = pb.Declaration.FromString(req.SerializeToString())
    assert ledger.bind(take, same, 5) == declaration._replace(pos=5)
    assert quoted == [4]
    other = Ledger(app, ledger.invoke, read_at=10)
    other.bind(take, same)
    same.payload = encode(hold.payload, Limit(label="A", units=3))
    assert ledger.bind(take, same).allocation == (stock.consume("warehouse", 3),)
    assert quoted == [4, 4, 3]
    req.kind = "commit"
    with pytest.raises(ProtocolError, match="lifecycle"):
        ledger.bind(take, req)


def test_inverse_cannot_be_granted_as_an_allocation():
    app = App("inverse")
    source = app.view("app.quota", "id", Limit)
    capacity = app.capacity(over=source, limit="units")

    @app.allocation(key=str)
    def take(key: str):
        yield capacity.consume(key, 1)

    @app.saga(over=source, actions=[take])
    async def command(saga: Saga, row: Limit) -> str:
        return await saga.commit(take, row.label)

    inverse = next(a for a in command.committed if a.inverse_of)
    with pytest.raises(ValueError, match="requires a saga"):
        app.workflow(over=source, maintain=[inverse])
    with pytest.raises(ValueError, match="requires a saga"):
        app.workflow(over=source, commit=[inverse])
    with pytest.raises(ValueError, match="compensation or undo"):
        app.saga(over=source, actions=[inverse])


def test_sample_contracts():
    app = App("store")

    @app.observable(ttl_ms=1000)
    async def balance(key: str) -> int:
        return 3

    @app.observable()
    async def cached(key: str) -> int:
        return 3

    @app.observable(ttl_ms=1000)
    async def wrong(key: int) -> int:
        return 3

    cap = app.capacity(over=balance)
    with pytest.raises(ValueError, match="TTL"):
        app.capacity(over=cached)
    with pytest.raises(ValueError, match="str"):
        app.capacity(over=wrong)
    with pytest.raises(ValueError, match="limit field"):
        app.capacity(over=balance, limit="units")

    @app.action(key=lambda item: item.label)
    async def apply(item: Limit) -> str:
        return item.label

    @app.allocation(applied_by=apply)
    def reserve(item: Limit):
        yield cap.consume(item.label, item.units)

    assert reserve.key is apply.key
    assert app.applications() == [("reserve", "apply")]

    @app.allocation(key=str)
    def unpaired(item: str):
        yield cap.consume(item, 1)

    with pytest.raises(ValueError, match="require applied_by"):
        app.demands(unpaired, '"a"')
    with pytest.raises(ValueError, match="no separate key"):
        app.allocation(key=str, applied_by=apply)

    def duplicate(item: Limit):
        yield cap.consume(item.label, item.units)

    with pytest.raises(ValueError, match="only one"):
        app.allocation(applied_by=apply)(duplicate)
    with pytest.raises(ValueError, match="compensated"):
        app.saga(over=app.view("app.orders", "id", Limit), actions=[reserve])

    @apply.undo
    async def undo(receipt: str) -> None:
        pass

    with pytest.raises(ValueError, match="commit-only"):
        _ = app.manifest
