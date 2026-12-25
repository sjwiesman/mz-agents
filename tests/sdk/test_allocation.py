"""Which allocation rules does the SDK accept, and what does it store for them?"""

from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Live, Saga, wait_for
from mz_workflows.sdk.app import encode
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.identities import account_name
from mz_workflows_runtime.inputs import Operation, StockInput
from mz_workflows_runtime.rules import Compiled, PostingChange
from tests.rules import policy, request as supplied


class Limit(BaseModel):
    units: Live
    label: str


def taken(compiled: Compiled | None) -> dict[str, int]:
    assert compiled
    return {
        account_name(post.account): post.units for post in compiled.postings if post.change == PostingChange.RAISES()
    }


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

    @app.allocation(key="self")
    def request(n: int):
        yield from rules

    for invalid, message in (
        ([], "empty"),
        ([foreign.take("a", 1)], "unknown pool"),
        ([stock.take("a", MAX_NUMBER + 1)], "at most"),
        ([stock.take("a", MAX_NUMBER), stock.take("a", 1)], "at most"),
        ([stock.add("a", 1)], None),
        ([drawers.take("a", 1)], None),
        ([seen.add("a")], None),
        ([stock.take("a", 1, estimate=True)], None),
        ([stock.take("a", 1).otherwise(stock.add("a", 1))], None),
    ):
        rules[:] = invalid
        with pytest.raises(ValueError, match=message):
            policy(app, request, 1)
    rules[:] = [stock.take("a", 2), stock.take("a", 2)]
    assert taken(policy(app, request, 1)) == {"stock/a": 4}
    with pytest.raises(ValueError):
        request.undo(lambda _: None)


def test_only_an_allocation_can_use_a_sampled_pool():
    app = App("sampled")
    items = app.view("app.items", "sku", Limit)

    @app.observable(ttl=timedelta(milliseconds=50))
    async def count(key: str) -> int:
        return 0

    stock = app.pool("stock", over=count)

    @app.action(key="self")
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
    declared = pb.Declaration(action="take", kind="commit", payload="2", rules=supplied(app, take, 2))
    deployed = load(app.build_artifact())
    bound = Policy(deployed, "go:k").bind(deployed.functions[go.name], declared)
    assert [(row.pool, row.key) for row in bound.stock] == [("stock", "a"), ("stock", "b")]

    for number, rule in enumerate((wait_for(stock.left("a") >= 1), stock.add("a", 1))):

        async def ask(key: str) -> str:
            return key

        ask.__name__ = f"ask{number}"
        call = app.observable(rules=lambda key, rule=rule: [rule])(ask)
        with pytest.raises(ValueError, match="only an allocation"):
            policy(app, call, "k")


def test_local_grants_and_guard_coverage():
    app = App("guards")
    source = app.view("app.inventory", "id", Limit)
    stock = app.pool("stock", over=source, limit="units")

    quoted = []

    @app.allocation(key="label")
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
    async def cost(ctx: Ctx, key: str) -> int:
        return await ctx.call(quote, key)

    async def decide(ctx: Ctx, row: Limit) -> Limit:
        return await ctx.commit(hold, row)

    for used, error in ((take, "direct views"), (cost, "expiring")):
        app.workflow(over=source, uses=[used], commit=[hold])(decide)
        with pytest.raises(ValueError, match=f"function decide: .*{error}"):
            app.build_artifact()
        del app.functions["decide"]

    deployed = load(app.build_artifact())
    grants, fn = Policy(deployed, "take:A"), deployed.functions[take.name]

    def declare(units: int) -> pb.Declaration:
        target = Limit(label="A", units=units)
        rules = supplied(app, hold, target)
        return pb.Declaration(action="hold", kind="maintain", payload=encode(hold.payload, target), rules=rules)

    req, smaller = declare(4), declare(3)
    assert quoted == [4, 3]
    [(kind, rules)] = grants.bind(fn, req).policies
    assert (kind, taken(rules)) == (Operation.MAINTAIN, {"stock/warehouse": 4})
    [(_, rules)] = grants.bind(fn, smaller).policies
    assert taken(rules) == {"stock/warehouse": 3}
    # The runtime compiles what the worker sent and never evaluates the policy itself.
    assert quoted == [4, 3]
    req.kind = "commit"
    with pytest.raises(ProtocolError, match="lifecycle"):
        grants.bind(fn, req)


def test_inverse_cannot_be_granted_as_an_allocation():
    app = App("inverse")
    source = app.view("app.quota", "id", Limit)
    quota = app.pool("quota", over=source, limit="units")

    @app.allocation(key="self")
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

    @app.action(key="label")
    async def apply(item: Limit) -> str:
        return item.label

    @app.allocation(applied_by=apply)
    def reserve(item: Limit):
        yield cap.take(item.label, item.units)

    assert reserve.key is apply.key
    [declared] = [action for action in app.specification.actions if action.allocation.applied_by]
    assert (declared.name, declared.allocation.applied_by) == ("reserve", "apply")
    assert taken(policy(app, reserve, Limit(units=2, label="a"))) == {"cap/a": 2}
    assert StockInput._fields == ("resource", "target", "pool", "key", "provider")

    @app.allocation(key="self")
    def unpaired(item: str):
        yield cap.take(item, 1)

    with pytest.raises(ValueError, match="require applied_by"):
        policy(app, unpaired, "a")
    with pytest.raises(ValueError, match="no separate key"):
        app.allocation(key="self", applied_by=apply)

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
        app.build_artifact()
