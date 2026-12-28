"""What fails shows in mw.failures, holds up nothing else, and goes on once somebody asks for it."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import ActionCtx, App, Ctx, EffectFailed, Live
from tests.ddir.test_providers import setup
from tests.ddir.test_unknown import Order, until

pytestmark = pytest.mark.usefixtures("mz")
FAILURES = "SELECT workflow, row_key, kind, name FROM failures ORDER BY row_key"
# As in the README.
RETRY = "INSERT INTO retries SELECT workflow, row_key FROM failures"


class Bill(BaseModel):
    order: str


def test_a_poison_row_fails_alone_and_can_be_retried():
    async def run():
        broken = True
        app = App("poison")
        source = app.view("app.orders", "id", Order)

        @app.workflow(over=source)
        async def ship(ctx: Ctx, order: Order) -> str:
            if order.zone == "bad" or (broken and order.id == "B"):
                raise ValueError("card 4111 is \0 in here")
            return order.zone

        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            await demo.expect({"ship:A": "West"})
            demo.db.execute("INSERT INTO app.orders (id, zone) VALUES ('B', 'East'), ('C', 'bad'), ('D', 'North')")
            # B and C fail. A and D do not notice.
            await until(demo, FAILURES, [("ship", "B", "raised", "ship"), ("ship", "C", "raised", "ship")])
            await demo.expect({"ship:A": "West", "ship:D": "North"})
            [(reason,), _] = demo.rows("SELECT reason FROM failures ORDER BY row_key")
            assert reason.startswith("ValueError") and "4111" not in reason

            # A new row runs again by itself.
            demo.db.execute("UPDATE app.orders SET zone = 'South' WHERE id = 'C'")
            await until(demo, FAILURES, [("ship", "B", "raised", "ship")])
            await demo.expect({"ship:A": "West", "ship:C": "South", "ship:D": "North"})

            # In vain, and then with success.
            [before] = demo.rows("SELECT since FROM failures")
            demo.db.execute(RETRY)
            async with asyncio.timeout(20):
                while demo.rows("SELECT since FROM failures") in ([before], []):
                    await asyncio.sleep(0.05)
            # A person who tidies up asks for nothing.
            [again] = demo.rows("SELECT since FROM failures")
            demo.db.execute("DELETE FROM retries")
            await asyncio.sleep(1)
            assert demo.rows("SELECT since FROM failures") == [again]
            broken = False
            demo.db.execute(RETRY)
            await until(demo, FAILURES, [])
            await demo.expect({"ship:A": "West", "ship:B": "East", "ship:C": "South", "ship:D": "North"})

    asyncio.run(run())


@pytest.mark.parametrize("answer", ["receipt", "refusal"])
def test_an_idempotent_action_goes_out_again_until_it_is_answered(answer):
    async def run():
        sent: list[str] = []
        app = App("again")
        source = app.view("app.orders", "id", Order)

        @app.action(key="order", idempotent=True, timeout=timedelta(milliseconds=200))
        async def charge(ctx: ActionCtx, bill: Bill) -> str:
            sent.append(ctx.id)
            if len(sent) < 3:
                await asyncio.sleep(5)
            if answer == "refusal":
                raise EffectFailed("no money")
            return "paid"

        @app.workflow(over=source, commit=[charge])
        async def ship(ctx: Ctx, order: Order) -> str:
            try:
                return await ctx.commit(charge, Bill(order=order.id))
            except EffectFailed as failed:
                return f"refused: {failed}"

        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            await until(demo, "SELECT owner, action FROM unknown_outcomes", [("ship:A", "charge")])
            expected = "paid" if answer == "receipt" else "refused: no money"
            await until(demo, "SELECT row_key, value FROM workflow_outputs", [("A", expected)])
            assert len(sent) == 3 and len(set(sent)) == 1
            assert demo.rows("SELECT * FROM unknown_outcomes") == demo.rows("SELECT * FROM failures") == []
            # The second loss adds no row, because a person's answer would then count twice.
            outcome = "result" if answer == "receipt" else "refusal"
            log = demo.rows("SELECT status FROM operation_history ORDER BY settled_at")
            assert log == [("unknown",), (outcome,)]

    asyncio.run(run())


@pytest.mark.parametrize("change", ["withdraw", "correct"])
def test_a_refusal_that_was_taken_back_does_not_count(change):
    """A person says no while the request goes out again, which does not count, and then takes it back."""

    async def run():
        sent = 0
        app = App("hasty")
        source = app.view("app.orders", "id", Order)

        @app.action(key="order", idempotent=True, timeout=timedelta(milliseconds=600))
        async def charge(ctx: ActionCtx, bill: Bill) -> str:
            nonlocal sent
            sent += 1
            if sent < 3:
                await asyncio.sleep(5)
            return "paid"

        @app.workflow(over=source, commit=[charge])
        async def ship(ctx: Ctx, order: Order) -> str:
            try:
                return await ctx.commit(charge, Bill(order=order.id))
            except EffectFailed as failed:
                return f"refused: {failed}"

        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            while sent < 2:
                await asyncio.sleep(0.01)
            [(operation,)] = demo.rows("SELECT operation FROM unknown_outcomes")
            demo.db.execute("INSERT INTO settlements (operation, refusal) VALUES (%s, 'never arrived')", [operation])
            # The second request is over by then, and the third is not yet out.
            await asyncio.sleep(1.2)
            assert sent == 2 and demo.rows("SELECT operation FROM unknown_outcomes") == [(operation,)]
            if change == "withdraw":
                demo.db.execute("DELETE FROM settlements")
            else:
                demo.db.execute("UPDATE settlements SET refusal = NULL, receipt = '\"R-77\"'")
            answer = "paid" if change == "withdraw" else "R-77"
            await until(demo, "SELECT row_key, value FROM workflow_outputs", [("A", answer)])

    asyncio.run(run())


def test_an_observable_without_an_answer_is_asked_three_times():
    async def run():
        asked: list[str] = []
        down = True
        app = App("outage")
        source = app.view("app.orders", "id", Order)

        @app.observable(version="1", timeout=timedelta(seconds=1))
        async def rate(zone: str) -> int:
            asked.append(zone)
            if down:
                raise ConnectionError("password in here")
            return 7

        @app.workflow(over=source, uses=[rate])
        async def quote(ctx: Ctx, order: Order) -> int:
            return await ctx.call(rate, order.zone)

        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            await until(demo, FAILURES, [("quote", "A", "unanswered", "rate")])
            assert len(asked) == 3
            assert "password" not in str(demo.rows("SELECT reason FROM failures"))
            down = False
            demo.db.execute(RETRY)
            await demo.expect({"quote:A": 7})
            assert demo.rows(FAILURES) == [] and len(asked) == 4

    asyncio.run(run())


@pytest.mark.parametrize("before", ["done", "refused", "held"])
def test_a_request_that_can_never_be_granted_is_visible(before):
    """The key is taken by another target, and only the row can change that."""

    async def run():
        app = App("stuck")
        source = app.view("app.orders", "id", Order)

        class Trip(BaseModel):
            order: str
            zone: str

        @app.action(key="order")
        async def send(ctx: ActionCtx, trip: Trip) -> str:
            if before == "refused":
                raise EffectFailed("no driver")
            return f"to {trip.zone}"

        @send.undo
        async def recall(ctx: ActionCtx, receipt: str) -> None:
            pass

        # Nothing updates a hold here.
        @app.workflow(
            over=source, maintain=[send] if before == "held" else [], commit=[] if before == "held" else [send]
        )
        async def ship(ctx: Ctx, order: Order) -> str:
            trip = Trip(order=order.id, zone=order.zone)
            try:
                return await (ctx.maintain if before == "held" else ctx.commit)(send, trip)
            except EffectFailed:
                return "refused"

        async with sandbox(app, setup) as demo, asyncio.timeout(60):
            first = {"ship:A": "refused" if before == "refused" else "to West"}
            await demo.expect(first)
            assert demo.rows(FAILURES) == []
            demo.db.execute("UPDATE app.orders SET zone = 'East' WHERE id = 'A'")
            await until(demo, FAILURES, [("ship", "A", "stuck", "send")])
            [(reason,)] = demo.rows("SELECT reason FROM failures")
            assert "West" in reason and "East" not in reason
            demo.db.execute("UPDATE app.orders SET zone = 'West' WHERE id = 'A'")
            await until(demo, FAILURES, [])
            await demo.expect(first)

    asyncio.run(run())


def test_a_key_with_two_rows_is_a_failure():
    """The simulator stands in for SQL. Here real views have the second row, and mw.failures is read as SQL."""

    class Rate(BaseModel):
        zone: str
        cents: int

    class Hall(BaseModel):
        hall: str
        seats: Live

    def tables(db):
        setup(db)
        db.execute("CREATE TABLE app.rates (zone text, cents int)")
        db.execute("INSERT INTO app.rates VALUES ('West', 4), ('East', 5)")
        db.execute("CREATE TABLE app.halls (hall text, seats int)")
        db.execute("INSERT INTO app.halls VALUES ('West', 9), ('East', 9), ('East', 9)")

    async def run():
        app = App("twice")
        source = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        seats = app.pool("seats", over=app.view("app.halls", "hall", Hall), limit="seats")

        @app.allocation(key="id")
        def seat(order: Order):
            yield seats.take(order.zone, 1)

        @app.workflow(over=source, uses=[rates])
        async def quote(ctx: Ctx, order: Order) -> int:
            rate = ctx.rows(rates).get(order.zone)
            return rate.cents if rate else 0

        @app.workflow(over=source, maintain=[seat])
        async def sit(ctx: Ctx, order: Order) -> str:
            return (await ctx.maintain(seat, order)).zone

        why = "SELECT workflow, row_key, kind, name, args #>> '{}' FROM failures ORDER BY workflow, row_key"
        async with sandbox(app, tables) as demo, asyncio.timeout(60):
            await demo.expect({"quote:A": 4, "sit:A": "West"})
            demo.db.execute("INSERT INTO app.orders (id, zone) VALUES ('B', 'East')")
            await until(demo, why, [("sit", "B", "ambiguous", "app.halls", "East")])
            await demo.expect({"quote:A": 4, "sit:A": "West", "quote:B": 5})

            # Without a number in either row there are still two of them.
            demo.db.execute("UPDATE app.halls SET seats = NULL WHERE hall = 'East'")

            # An equal second row is one too many as well.
            demo.db.execute("INSERT INTO app.rates VALUES ('West', 4)")
            rate = ("quote", "A", "ambiguous", "app.rates", "West")
            await until(demo, why, [rate, ("sit", "B", "ambiguous", "app.halls", "East")])
            demo.db.execute("INSERT INTO app.orders (id, zone) VALUES ('B', 'North')")
            row = ("ambiguous", "app.orders", "B")
            await until(demo, why, [rate, ("quote", "B", *row), ("sit", "B", *row)])
            await demo.expect({"quote:A": 4, "sit:A": "West", "quote:B": 5}, invalid=("quote:A", "quote:B"))

            demo.db.execute("DELETE FROM app.orders WHERE zone = 'North'")
            demo.db.execute("UPDATE app.rates SET cents = 7 WHERE zone = 'West' AND cents = 4")
            demo.db.execute("DELETE FROM app.halls WHERE hall = 'East'")
            demo.db.execute("INSERT INTO app.halls VALUES ('East', 9)")
            await until(demo, why, [rate])
            demo.db.execute("DELETE FROM app.rates WHERE zone = 'West'")
            demo.db.execute("INSERT INTO app.rates VALUES ('West', 8)")
            await until(demo, why, [])
            await demo.expect({"quote:A": 8, "sit:A": "West", "quote:B": 5, "sit:B": "East"})

    asyncio.run(run())
