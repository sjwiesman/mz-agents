"""Which allocation rules does the SDK accept, and what does it store for them?"""

from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, HelperCtx, Live, Saga, wait_for
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import Policy
from mz_workflows.runtime.inputs import MAINTAIN, StockInput
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.rules import MOST, POST, Compiled


class Limit(BaseModel):
    units: Live
    label: str


def taken(policy: Compiled) -> dict[str, int]:
    return {t.name: t.units for t in policy.terms if t.part == POST}


def test_allocation_rules():
    app = App("shop")
    inventory = app.view("app.items", "sku", Limit)
    stock = app.pool("stock", over=inventory, limit="units")
    drawers = app.pool("drawers", limit=3, reusable=True)
    seen = app.counter("seen", window=timedelta(milliseconds=10))
    foreign = App("other").pool("foreign", limit=1)
    with pytest.raises(ValueError):
        stock.take("a", -1)
    with pytest.raises(TypeError):
        stock.take("a", True)
    rules: list = []

    @app.allocation(key=str)
    def request(n: int):
        yield from rules

    for invalid, message in (
        ([], "empty"),
        ([foreign.take("a", 1)], "unknown pool"),
        ([stock.take("a", MOST + 1)], "at most"),
        ([stock.take("a", MOST), stock.take("a", 1)], "at most"),
        ([stock.add("a", 1)], None),
        ([drawers.take("a", 1)], None),
        ([seen.add("a")], None),
        ([stock.take("a", 1, estimate=True)], None),
        ([stock.take("a", 1).otherwise(stock.add("a", 1))], None),
    ):
        rules[:] = invalid
        with pytest.raises(ValueError, match=message):
            app.allocation_policy(request, 1)
    rules[:] = [stock.take("a", 2), stock.take("a", 2)]
    assert taken(app.allocation_policy(request, 1)) == {"stock/a": 4}
    with pytest.raises(ValueError):
        request.undo(lambda _: None)


def test_only_an_allocation_can_use_a_sampled_pool():
    app = App("sampled")
    items = app.view("app.items", "sku", Limit)

    @app.observable(ttl=timedelta(milliseconds=50))
    async def count(key: str) -> int:
        return 0

    stock = app.pool("stock", over=count)

    @app.action(key=str)
    async def buy(n: int) -> int:
        return n

    @app.allocation(applied_by=buy)
    def take(n: int):
        yield stock.take("a", 0)
        yield stock.take("b", n)

    @app.workflow(over=items, commit=[take, buy])
    async def go(ctx: Ctx, row: Limit) -> str:
        return ""

    # A line of zero units still needs the count, because its test reads it.
    declared = pb.Declaration(action="take", kind="commit", payload="2")
    bound = Policy(app, "go:k").bind(go, declared)
    assert [(row.pool, row.key) for row in bound.stock] == [("stock", "a"), ("stock", "b")]

    for number, rule in enumerate((wait_for(stock.left("a") >= 1), stock.add("a", 1))):

        async def ask(key: str) -> str:
            return key

        ask.__name__ = f"ask{number}"
        call = app.observable(rules=lambda key, rule=rule: [rule])(ask)
        with pytest.raises(ValueError, match="only an allocation"):
            app.call_policy(call, "k")


def test_local_grants_and_guard_coverage():
    app = App("guards")
    source = app.view("app.inventory", "id", Limit)
    stock = app.pool("stock", over=source, limit="units")

    quoted = []

    @app.allocation(key=lambda item: item.label)
    def hold(item: Limit):
        quoted.append(item.units)
        yield stock.take("warehouse", item.units)

    @app.workflow(over=source, maintain=[hold])
    async def take(ctx: Ctx, row: Limit) -> Limit:
        return await ctx.maintain(hold, row)

    @app.observable(ttl=timedelta(milliseconds=100))
    async def quote(item: str) -> int:
        return 1

    @app.compute(uses=[quote])
    async def cost(ctx: HelperCtx, key: str) -> int:
        return await ctx.call(quote, key)

    async def decide(ctx: Ctx, row: Limit) -> Limit:
        return await ctx.commit(hold, row)

    with pytest.raises(ValueError, match="direct view"):
        app.workflow(over=source, uses=[take], commit=[hold])(decide)
    with pytest.raises(ValueError, match="expiring"):
        app.workflow(over=source, uses=[cost], commit=[hold])(decide)

    policy = Policy(app, "take:A")
    target = encode(hold.payload, Limit(label="A", units=4))
    req = pb.Declaration(action="hold", kind="maintain", payload=target)
    [(kind, rules)] = policy.bind(take, req).policies
    assert (kind, taken(rules)) == (MAINTAIN, {"stock/warehouse": 4})
    same = pb.Declaration.FromString(req.SerializeToString())
    assert quoted == [4]
    other = Policy(app, "take:A")
    other.bind(take, same)
    same.payload = encode(hold.payload, Limit(label="A", units=3))
    [(_, rules)] = policy.bind(take, same).policies
    assert taken(rules) == {"stock/warehouse": 3}
    assert quoted == [4, 4, 3]
    req.kind = "commit"
    with pytest.raises(ProtocolError, match="lifecycle"):
        policy.bind(take, req)


def test_inverse_cannot_be_granted_as_an_allocation():
    app = App("inverse")
    source = app.view("app.quota", "id", Limit)
    quota = app.pool("quota", over=source, limit="units")

    @app.allocation(key=str)
    def take(key: str):
        yield quota.take(key, 1)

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

    @app.observable(ttl=timedelta(seconds=1))
    async def balance(key: str) -> int:
        return 3

    @app.observable()
    async def cached(key: str) -> int:
        return 3

    @app.observable(ttl=timedelta(seconds=1))
    async def wrong(key: int) -> int:
        return 3

    cap = app.pool("cap", over=balance)
    with pytest.raises(ValueError, match="TTL"):
        app.pool("a", over=cached)
    with pytest.raises(ValueError, match="str"):
        app.pool("b", over=wrong)
    with pytest.raises(ValueError, match="no other options"):
        app.pool("c", over=balance, limit="units")

    @app.action(key=lambda item: item.label)
    async def apply(item: Limit) -> str:
        return item.label

    @app.allocation(applied_by=apply)
    def reserve(item: Limit):
        yield cap.take(item.label, item.units)

    assert reserve.key is apply.key
    assert app.applications() == [("reserve", "apply")]
    assert taken(app.allocation_policy(reserve, Limit(units=2, label="a"))) == {"cap/a": 2}
    assert StockInput._fields == ("resource", "target", "pool", "key", "provider")

    @app.allocation(key=str)
    def unpaired(item: str):
        yield cap.take(item, 1)

    with pytest.raises(ValueError, match="require applied_by"):
        app.allocation_policy(unpaired, "a")
    with pytest.raises(ValueError, match="no separate key"):
        app.allocation(key=str, applied_by=apply)

    def duplicate(item: Limit):
        yield cap.take(item.label, item.units)

    with pytest.raises(ValueError, match="only one"):
        app.allocation(applied_by=apply)(duplicate)
    with pytest.raises(ValueError, match="compensated"):
        app.saga(over=app.view("app.orders", "id", Limit), actions=[reserve])

    @apply.undo
    async def undo(receipt: str) -> None:
        pass

    with pytest.raises(ValueError, match="commit-only"):
        _ = app.manifest
