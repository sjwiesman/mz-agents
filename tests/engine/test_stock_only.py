"""Test the limits of attributing changes using only current quantities."""

import asyncio
import json
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo

from mz_workflows import App, Ctx, EffectFailed
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import connect, feed
from scripts.cycle_demo import event, until
from tests.engine.test_booking import compact
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab, lab
from tests.reference import cycle
from tests.reference.db import scratch
from tests.reference.local_actions import HERE, schema
from tests.reference.stock_app import Cart, Order, app, calls


def exclusive(mz, tmp_path):
    scripts = schema(tmp_path)
    path = SQL / "prefix.sql"
    prefix = path.read_text().replace("CREATE VIEW ordered_accesses AS", "CREATE VIEW raw_accesses AS")
    # Restrict casts to the quota payload even when the optimizer moves
    # the expression through the union with the derived adjustments.
    prefix = prefix.replace(
        "val::jsonb->>", "(CASE WHEN scope = 'quota' AND val ~ '^\\[-?[0-9]' THEN val END)::jsonb->>"
    )
    i = prefix.index("CREATE INDEX ordered_key")
    variant = tmp_path / "exclusive.sql"
    variant.write_text(prefix[:i] + (HERE / "stock_only.sql").read_text() + prefix[i:])
    scripts[scripts.index(str(path))] = str(variant)
    return run_lab(mz, app, scripts)


@asynccontextmanager
async def run_lab(mz, application, scripts):
    with scratch(mz, *scripts) as db:
        cycle.install(db, application)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(180),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(application) as socket,
        ):
            yield Lab(db, application, writer, stream, socket, calls)


def test_indistinguishable(mz, tmp_path):
    """Two policies see exactly the same business inputs and each fails in one world."""

    async def trace(mode):
        async with mode(mz, tmp_path) as t:
            await t.supply(X=10)
            await t.drive("a", {"X": 2}, paid=True)
            await t.drain()
            assert t.balances() == {"X": 8}
            await t.drive("b", {"X": 7}, paid=True)
            await t.drain(stop_before_actions=True)
            stale = await t.request("b")
            await compact(t.writer)
            await t.supply(X=8)
            await compact(t.writer)
            assert await t.send(stale) == {stale.ticket: "retry"}
            available = t.balances()["X"]
            await t.drain()
            return available, t.outputs()["fulfill:b"]

    # If a shipped, keeping its charge refuses a feasible order. If someone
    # else bought two, releasing a's charge oversells by one when a ships.
    assert asyncio.run(trace(lab)) == (6, "rejected")
    assert asyncio.run(trace(exclusive)) == (8, "committed")


def test_exclusive_pool(mz, tmp_path):
    async def run():
        async with exclusive(mz, tmp_path) as t:
            await t.supply(X=10, Y=4)
            await t.drive("a", {"X": 3, "Y": 2})
            await t.drive("hold", {"X": 1})
            await t.drain()
            await t.drive("a", {"X": 3, "Y": 2}, paid=True)
            await t.drain()
            await t.drive("a")
            await t.drain()
            assert t.balances() == {"X": 6, "Y": 2}
            await compact(t.writer)
            await t.supply(X=9, Y=2)
            assert t.balances() == {"X": 6, "Y": 2}
            await t.supply(X=12)
            assert t.balances() == {"X": 9, "Y": 2}
            await compact(t.writer)
            await t.supply(X=10)
            await t.drive("hold")
            await t.drain()
            await compact(t.writer)
            assert t.balances() == {"X": 10, "Y": 2}
            assert t.rows("SELECT used FROM capacity_usage ORDER BY partition_key") == [(0,), (0,)]
            assert not t.rows("SELECT * FROM ordered_accesses")
            # Replaying the original purchase after collection reuses its
            # receipt. Fresh independent proposals compete for current stock.
            await t.drive("a", {"X": 3, "Y": 2}, paid=True)
            await t.drain()
            assert t.outputs() == {"fulfill:a": "committed"}
            assert t.balances() == {"X": 10, "Y": 2}
            for key in ("b", "c"):
                await t.drive(key, {"X": 6}, paid=True)
            await t.drain(stop_before_actions=True)
            outcomes = await t.send(await t.request("b"), await t.request("c"))
            assert sorted(outcomes.values()) == ["accept", "deny"]
            await t.drain()
            assert t.balances()["X"] == 4
            # A six-unit shipment and a simultaneous four-unit restock
            # appear as a drop of two. The rule undercredits by four.
            await t.supply(X=8)
            await compact(t.writer)
            assert t.balances()["X"] == 4
            assert t.rows("SELECT used FROM capacity_usage WHERE partition_key='X'") == [(4,)]

    asyncio.run(run())


def test_fresh_read_after_purchase(mz):
    """A refresh clears only covered charges, even if another purchase crosses its read."""
    shop = App("fresh-read")
    orders = shop.view("app.orders", "id", Order)
    warehouse = {"X": 10, "Y": 5}
    purchases = []
    reading, resume = asyncio.Event(), asyncio.Event()
    pause = False

    # This read deliberately spans a complete second purchase on Materialize.
    # The lab timeout bounds the race independently of provider latency.
    @shop.observable(ttl_ms=600_000, timeout_ms=120_000)
    async def available(sku: str) -> int:
        if pause and sku == "X":
            reading.set()
            await resume.wait()
        return warehouse[sku]

    capacity = shop.capacity(over=available)

    @shop.action(key=lambda cart: cart.id)
    async def purchase(cart: Cart) -> str:
        if cart.id == "declined":
            raise EffectFailed("no debit")
        for sku, units in cart.items.items():
            warehouse[sku] -= units
        purchases.append(cart.id)
        return "applied"

    @shop.allocation(applied_by=purchase)
    def stock(cart: Cart):
        for sku, units in cart.items.items():
            yield capacity.consume(sku, units)

    @shop.workflow(over=orders, commit=[stock, purchase])
    async def fulfill(ctx: Ctx, order: Order) -> str:
        try:
            await ctx.commit(stock, order.cart)
            return await ctx.commit(purchase, order.cart)
        except EffectFailed:
            return "declined"

    async def run():
        nonlocal pause
        async with (
            run_lab(mz, shop, cycle.SCHEMA) as t,
            connection(shop) as second,
            await connect(make_conninfo(mz, dbname=t.db.info.dbname)) as reader,
        ):
            x, y = capacity.prefix + "X", capacity.prefix + "Y"

            async def sample(key):
                proposal = await cycle.sample(reader, second, shop, key)
                assert proposal
                return proposal

            await t.drive("a", {"X": 2, "Y": 1}, paid=True)
            await t.drain(stop_before_actions=True)
            await t.send(await sample(x), await sample(y))
            await t.drain(skip_samples=True)
            assert t.outputs() == {"fulfill:a": "applied"}
            assert warehouse == {"X": 8, "Y": 4}
            await t.drive("a")
            await t.drain(skip_samples=True)
            await compact(t.writer)

            # A restock hides the entire X purchase. An unrelated sale reduces Y.
            warehouse["X"] += 2
            warehouse["Y"] -= 1
            first, duplicate = await sample(y), await sample(y)
            assert await t.send(first) == {first.ticket: "accept"}
            await compact(t.writer)
            assert await t.send(duplicate) == {duplicate.ticket: "retry"}
            assert t.balances() == {"X": 8, "Y": 3}

            # A real second worker applies b after the read starts but before
            # the warehouse returns the number. Releasing a alone leaves a
            # misleading four units available, so c must wait for a clean read.
            pause = True
            in_flight = asyncio.create_task(sample(x))
            await reading.wait()
            await t.drive("b", {"X": 3}, paid=True)
            await t.drain(skip_samples=True)
            resume.set()
            pause = False
            overlap = await in_flight
            assert json.loads(overlap.writes["limit", x]) == [7, 1]
            assert json.loads(overlap.writes["quota", x]) == [-2, None]
            await t.send(overlap)
            await compact(t.writer)
            assert t.balances() == {"X": None, "Y": 3}
            assert t.rows("SELECT units FROM samples WHERE k=%s", x) == [(3,)]
            await t.drive("c", {"X": 7}, paid=True)
            await t.drain(skip_samples=True)
            assert not t.rows("SELECT * FROM operations WHERE subkey='c'")
            await t.drain()
            assert t.outputs()["fulfill:c"] == "applied"
            assert t.balances() == warehouse == {"X": 0, "Y": 3}
            await t.drive("declined", {"Y": 2}, paid=True)
            await t.drain()
            assert t.outputs()["fulfill:declined"] == "declined"
            assert t.balances() == warehouse
            await compact(t.writer)
            assert not t.rows("SELECT * FROM pending_applications")
            assert not t.rows("SELECT * FROM ordered_accesses")
            assert t.rows("SELECT used FROM capacity_usage ORDER BY partition_key") == [(0,), (0,)]
            await t.drive("a", {"X": 2, "Y": 1}, paid=True)
            await t.drain()
            assert t.balances() == warehouse
            assert purchases == ["a", "b", "c"]

    asyncio.run(run())


def test_live_refresh_and_promotion(mz):
    """Invalid samples cannot deny a hold. A waiting hold sees restocks at expiry."""
    shop = App("live")
    orders = shop.view("app.orders", "id", Order)
    reads, purchases = [], []
    units = 1

    @shop.observable(ttl_ms=2000)
    async def available(sku: str) -> int:
        reads.append(sku)
        return -1 if len(reads) == 1 else units

    inventory = shop.capacity(over=available)

    @shop.action(key=lambda cart: cart.id)
    async def purchase(cart: Cart) -> str:
        nonlocal units
        units -= cart.items["X"]
        purchases.append(cart.id)
        return "sold"

    @shop.allocation(applied_by=purchase)
    def take(cart: Cart):
        yield inventory.consume("X", cart.items["X"])

    @shop.workflow(over=orders, maintain=[take], commit=[take, purchase])
    async def fulfill(ctx: Ctx, order: Order) -> str:
        try:
            if order.paid:
                await ctx.commit(take, order.cart)
                return await ctx.commit(purchase, order.cart)
            await ctx.maintain(take, order.cart)
            return "held"
        except EffectFailed:
            return "waiting"

    async def run(db):
        nonlocal units
        cycle.install(db, shop)
        cart = Cart(id="one", items={"X": 2})
        event(db, "a", 1, Order(cart=cart), source="app.orders")

        def output():
            return db.execute("SELECT value FROM workflow_outputs WHERE row_key='a'").fetchone()

        url = make_conninfo(mz, dbname=db.info.dbname)
        async with cycle.running(url, shop, workers=2):
            await until(lambda: output() == ("waiting",))
            assert len(reads) >= 2 and not purchases
            assert db.execute("SELECT count(*) FROM operations WHERE status='refusal'").fetchone() == (1,)
            units = 3
            await until(lambda: output() == ("held",))
            assert not purchases
            event(db, "a", 2, Order(cart=cart, paid=True), source="app.orders")
            await until(lambda: output() == ("sold",))
            await until(lambda: db.execute("SELECT used FROM capacity_usage").fetchone() == (0,))
            assert units == 1 and purchases == ["one"]

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db))
