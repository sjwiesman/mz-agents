"""Delivery needs fresh authority. Settlement belongs to the original assignment."""

import asyncio
from datetime import timedelta

import pytest

from examples.sandbox import sandbox
from mz_workflows import App, Ctx
from mz_workflows.ddir import engine
from tests.ddir.test_quote import Order


def setup(db):
    db.execute("CREATE TABLE app.orders(id text,boxes int,zone text)")
    db.execute("INSERT INTO app.orders VALUES ('A',1,'West')")


@pytest.mark.parametrize("sent", [False, True])
def test_withdrawal_during_delivery(mz, monkeypatch, sent):
    async def run():
        app = App("cancel")
        source = app.view("app.orders", "id", Order)
        paused = asyncio.Event()
        release = asyncio.Event()
        calls = []

        attempts = app.resource("placements", limit=1)

        @app.action(key=str, admission=lambda zone: attempts.consume())
        async def hold(zone: str) -> str:
            calls.append("hold")
            if sent:
                paused.set()
                await release.wait()
            return zone

        @hold.undo
        async def remove(receipt: str) -> None:
            calls.append("remove")

        @app.workflow(over=source, maintain=[hold])
        async def claim(ctx: Ctx, order: Order) -> str:
            return await ctx.maintain(hold, order.zone)

        deliver = engine.deliver

        async def delayed(*args):
            if not sent:
                paused.set()
                await release.wait()
            return await deliver(*args)

        monkeypatch.setattr(engine, "deliver", delayed)
        async with sandbox(app, setup) as demo, asyncio.timeout(20):
            await paused.wait()
            demo.db.execute("DELETE FROM app.orders")
            release.set()
            await demo.expect({})
            assert calls == (["hold", "remove"] if sent else [])
            # Cleanup still runs when the forward pool is exhausted.
            assert dict(demo.rows("SELECT source, used FROM capacity_usage")) == {
                "placements": int(sent),
                "cleanup/placements": int(sent),
            }

    asyncio.run(run())


def test_claim_window(mz):
    async def run():
        app = App("meter")
        source = app.view("app.orders", "id", Order)
        calls = []

        attempts = app.resource("requests", limit=1, window=timedelta(milliseconds=800))

        @app.observable(admission=lambda zone: attempts.consume())
        async def ask(zone: str) -> str:
            calls.append(zone)
            return zone

        @app.workflow(over=source, observes=[ask])
        async def choose(ctx: Ctx, order: Order) -> str:
            return await ctx.observe(ask, order.zone)

        async with sandbox(app, setup, workers=2) as demo, asyncio.timeout(20):
            demo.db.execute("INSERT INTO app.orders VALUES ('B',1,'East')")
            while len(rows := demo.rows("SELECT started_ms,settled_at FROM answer_heads ORDER BY started_ms")) != 2:
                await asyncio.sleep(0.05)
            assert rows[1][0] >= rows[0][1] + 800
            await demo.expect({"choose:A": "West", "choose:B": "East"})
            assert sorted(calls) == ["East", "West"]

    asyncio.run(run())


def test_observation_expiry(mz):
    async def run():
        app = App("expiry")
        source = app.view("app.orders", "id", Order)
        calls = []

        @app.observable(ttl_ms=800)
        async def ask(zone: str) -> int:
            calls.append(zone)
            return len(calls)

        @app.workflow(over=source, observes=[ask])
        async def count(ctx: Ctx, order: Order) -> int:
            return await ctx.observe(ask, order.zone)

        async with sandbox(app, setup) as demo, asyncio.timeout(20):
            while not demo.rows("SELECT owner FROM workflow_outputs WHERE encoded='2'"):
                await asyncio.sleep(0.05)
            assert calls == ["West", "West"]

    asyncio.run(run())


def test_commit_refusal_is_shared(mz):
    from mz_workflows import EffectFailed

    async def run():
        app = App("shared")
        orders = app.view("app.orders", "id", Order)
        calls = []

        @app.action(key=str)
        async def buy(zone: str) -> str:
            calls.append(zone)
            raise EffectFailed("sold out")

        @app.workflow(over=orders, commit=[buy])
        async def place(ctx: Ctx, order: Order) -> str:
            try:
                return await ctx.commit(buy, order.zone)
            except EffectFailed:
                return "declined"

        async with sandbox(app, setup, workers=2) as demo:
            await demo.expect({"place:A": "declined"})
            demo.db.execute("INSERT INTO app.orders VALUES ('B',1,'West')")
            await demo.expect({"place:A": "declined", "place:B": "declined"})
            assert calls == ["West"]

    asyncio.run(run())
