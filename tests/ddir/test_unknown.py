"""A write that may have happened stops its workflow, and nothing is sent again until somebody settles it."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import ActionCtx, App, Ctx, EffectFailed, EffectUnknown, Saga, require
from tests.ddir.test_providers import setup


class Order(BaseModel):
    id: str
    zone: str


class Load(BaseModel):
    order: str
    carrier: str


class Leg(BaseModel):
    order: str
    item: str


async def until(demo, query, expected):
    async with asyncio.timeout(20):
        while (rows := demo.rows(query)) != expected:
            await asyncio.sleep(0.05)
    return rows


def booking(sent, *, lost=("West",)):
    """Offer an order to its own carrier, then to a second one if the first refuses."""
    app = App("unknown")
    source = app.view("app.orders", "id", Order)
    booked = app.counter("booked")

    def once(load: Load):
        yield require(booked.count(load.order) <= 0)
        yield booked.add(load.order, when="done")

    @app.action(key=("order", "carrier"), rules=once, timeout=timedelta(milliseconds=200))
    async def book(load: Load) -> str:
        sent.append(load.carrier)
        if load.carrier in lost:
            await asyncio.sleep(5)
        return f"truck from {load.carrier}"

    @app.workflow(over=source, commit=[book])
    async def ship(ctx: Ctx, order: Order) -> str:
        try:
            return await ctx.commit(book, Load(order=order.id, carrier=order.zone))
        except EffectFailed as failed:
            return f"{failed}, then {await ctx.commit(book, Load(order=order.id, carrier='East'))}"

    return app, book


def settle(demo, *, receipt: str | None = None, refusal: str | None = None):
    """Write down what a person found out about the only unknown outcome."""
    demo.db.execute(
        "INSERT INTO settlements SELECT operation, %s::jsonb, %s::text FROM unknown_outcomes", (receipt, refusal)
    )


UNKNOWN = "SELECT owner, action, action_key, reason FROM unknown_outcomes"
OPEN = [("ship:A", "book", "A/West", "no answer within 0.2 seconds")]


@pytest.mark.parametrize("happened", [True, False])
def test_a_timeout_never_books_twice_and_settling_it_resumes_the_run(mz, happened):
    async def run():
        sent = []
        app, _ = booking(sent)
        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            await until(demo, UNKNOWN, OPEN)
            await demo.expect({})
            assert sent == ["West"]
            # A receipt of the wrong type changes nothing.
            settle(demo, receipt="7")
            await asyncio.sleep(0.5)
            assert demo.rows(UNKNOWN) == OPEN and sent == ["West"]
            if happened:
                settle(demo, receipt='"truck 9"')
                await until(demo, UNKNOWN, [])
                await demo.expect({"ship:A": "truck 9"})
                assert sent == ["West"]
            else:
                settle(demo, refusal="no truck")
                await until(demo, UNKNOWN, [])
                await demo.expect({"ship:A": "no truck, then truck from East"})
                assert sent == ["West", "East"]

    asyncio.run(run())


def test_a_lookup_settles_it_without_a_person(mz):
    async def run():
        sent, asked = [], []
        app, book = booking(sent)

        @book.lookup(every=timedelta(milliseconds=300))
        async def find(ctx: ActionCtx, load: Load) -> str:
            asked.append(ctx.id)
            if len(asked) < 3:
                raise EffectUnknown("not in the list yet")
            return "truck 9"

        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            [(operation,)] = await until_any(demo, "SELECT operation FROM unknown_outcomes")
            await until(demo, UNKNOWN, [])
            await demo.expect({"ship:A": "truck 9"})
            assert sent == ["West"] and asked == [operation] * 3

    asyncio.run(run())


async def until_any(demo, query):
    async with asyncio.timeout(20):
        while not (rows := demo.rows(query)):
            await asyncio.sleep(0.05)
    return rows


def test_a_lost_undo_waits_for_a_person(mz):
    async def run():
        app, calls = App("undo"), []
        source = app.view("app.orders", "id", Order)

        @app.action(key="self")
        async def hold(zone: str) -> str:
            calls.append("hold")
            return zone

        @hold.undo
        async def remove(receipt: str) -> None:
            calls.append("remove")
            raise ConnectionError("password in here")

        @app.workflow(over=source, maintain=[hold])
        async def claim(ctx: Ctx, order: Order) -> str:
            return await ctx.maintain(hold, order.zone)

        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            await demo.expect({"claim:A": "West"})
            demo.db.execute("DELETE FROM app.orders")
            await until(
                demo, "SELECT action_key, target, reason FROM unknown_outcomes", [("West", None, "the provider failed")]
            )
            demo.db.execute("INSERT INTO app.orders VALUES ('B',1,'West')")
            await demo.expect({})
            assert calls == ["hold", "remove"]
            settle(demo, receipt="null")
            await until(demo, "SELECT operation FROM unknown_outcomes", [])
            await demo.expect({"claim:B": "West"})
            assert calls == ["hold", "remove", "hold"]

    asyncio.run(run())


def test_a_rule_that_refuses_a_booking_says_why(mz):
    async def run():
        sent = []
        app, book = booking(sent, lost=())

        @app.workflow(over=app.views["app.orders"], commit=[book])
        async def again(ctx: Ctx, order: Order) -> str:
            await ctx.commit(book, Load(order=order.id, carrier=order.zone))
            try:
                return await ctx.commit(book, Load(order=order.id, carrier="North"))
            except EffectFailed as failed:
                return str(failed)

        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            await demo.expect({"ship:A": "truck from West", "again:A": "a rule failed: booked/A is 1 over"})
            assert sent == ["West"]

    asyncio.run(run())


def test_a_saga_stops_until_each_outcome_is_known(mz):
    async def run():
        app, calls = App("trip"), []
        source = app.view("app.orders", "id", Order)

        @app.action(key=("order", "item"))
        async def reserve(leg: Leg) -> str:
            calls.append(leg.item)
            if leg.item == "room":
                raise ConnectionError
            return leg.item

        @reserve.compensate
        async def cancel(receipt: str) -> None:
            calls.append(f"cancel {receipt}")
            raise ConnectionError

        @app.saga(over=source, actions=[reserve])
        async def book(saga: Saga, order: Order) -> str:
            await saga.commit(reserve, Leg(order=order.id, item="rail"))
            try:
                await saga.commit(reserve, Leg(order=order.id, item="room"))
            except Exception:  # noqa: BLE001
                calls.append("swallowed")
            return "booked"

        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            await until_any(demo, "SELECT operation FROM unknown_outcomes")
            await demo.expect({})
            assert calls == ["rail", "room"]
            settle(demo, refusal="no such room")
            await until(demo, "SELECT action FROM unknown_outcomes", [("reserve$compensate",)])
            await demo.expect({})
            assert calls == ["rail", "room", "cancel rail"]
            settle(demo, receipt="null")
            await until(demo, "SELECT action FROM unknown_outcomes", [])
            await demo.expect(
                {"book:A": {"status": "compensated", "failed_action": "reserve", "reason": "no such room"}}
            )
            assert calls == ["rail", "room", "cancel rail"]

    asyncio.run(run())
