"""A workflow that needs a missing row waits for it, and lets go of nothing in the meantime."""

import asyncio

from pydantic import BaseModel

from mz_workflows import App, Ctx, ReadCtx
from tests.ddir.test_quote import OUTPUT, Order, Rate, running, wait

MISSING = "SELECT workflow, row_key, name, args::text, source, key FROM mw.missing_rows ORDER BY 1, 2"


class Want(BaseModel):
    id: str
    boxes: int
    price: int


def docks(app: App, sent: list):
    @app.action(key="id")
    async def hold(want: Want) -> str:
        sent.append(("hold", want.boxes, want.price))
        return "held"

    @hold.update
    async def change(receipt: str, want: Want) -> str:
        sent.append(("change", want.boxes, want.price))
        return "changed"

    @hold.undo
    async def free(receipt: str) -> None:
        sent.append(("free",))

    return hold


def test_a_hold_outlives_the_row_it_needs(mz):
    async def run():
        app, sent = App("needs"), []
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        hold = docks(app, sent)

        @app.workflow(over=orders, uses=[rates], maintain=[hold])
        async def reserve(ctx: Ctx, order: Order) -> str:
            rate = ctx.rows(rates)[order.zone]
            return await ctx.maintain(hold, Want(id="A17", boxes=order.boxes, price=rate.price))

        def without_rate(db):
            db.execute("DELETE FROM app.rates WHERE zone='West'")

        needed = [("reserve", "A17", "reserve", None, "app.rates", "West")]
        async with running(mz, app, extra=without_rate) as db:
            await wait(db, MISSING, needed)
            assert not sent and not db.execute("SELECT * FROM mw.failures").fetchall()
            db.execute("INSERT INTO app.rates VALUES ('West',4)")
            await wait(db, OUTPUT, [("A17", "held")])
            await wait(db, MISSING, [])
            db.execute("DELETE FROM app.rates WHERE zone='West'")
            await wait(db, MISSING, needed)
            await wait(db, OUTPUT, [])
            db.execute("INSERT INTO app.rates VALUES ('West',5)")
            await wait(db, OUTPUT, [("A17", "changed")])
            # The hold was never released, only changed.
            assert sent == [("hold", 3, 4), ("change", 3, 5)]
            db.execute("DELETE FROM app.rates WHERE zone='West'")
            await wait(db, MISSING, needed)
            db.execute("DELETE FROM app.orders")
            await wait(db, MISSING, [])
            await wait(db, "SELECT count(*) FROM mw.confirmed WHERE target IS NULL", [(1,)])
            assert sent[2:] == [("free",)]

    asyncio.run(run())


def test_one_view_drives_and_the_other_is_only_consulted(mz):
    """Boxes stand for the revision of the order. Only a new one looks the rate up again."""

    async def run():
        app, sent = App("sampled"), []
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        hold = docks(app, sent)

        @app.compute(uses=[rates])
        async def rate_for(ctx: Ctx, zone: str, revision: int) -> int:
            return ctx.rows(rates)[zone].price

        @app.workflow(over=orders, uses=[rate_for], maintain=[hold])
        async def reserve(ctx: Ctx, order: Order) -> int:
            price = await ctx.freeze(rate_for, order.zone, order.boxes)
            await ctx.maintain(hold, Want(id="A17", boxes=order.boxes, price=price))
            return order.boxes * 100 + price

        needed = [("reserve", "A17", "rate_for", '["West",4]', "app.rates", "West")]
        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 304)])
            db.execute("UPDATE app.rates SET price=9 WHERE zone='West'")
            db.execute("DELETE FROM app.rates WHERE zone='West'")
            db.execute("UPDATE app.orders SET boxes=4")
            await wait(db, MISSING, needed)
            assert sent == [("hold", 3, 4)]
            db.execute("INSERT INTO app.rates VALUES ('West',7)")
            await wait(db, OUTPUT, [("A17", 407)])
            assert sent == [("hold", 3, 4), ("change", 4, 7)]

    asyncio.run(run())


def test_a_decision_waits_for_another_decision(mz):
    async def run():
        app = App("chain")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)

        @app.decision(over=rates)
        def approve(ctx: ReadCtx, rate: Rate) -> int | None:
            return None if rate.price == 4 else rate.price

        @app.decision(over=orders, uses=[approve])
        def settle(ctx: ReadCtx, order: Order) -> str:
            return f"approved {ctx.rows(approve)[order.zone]}"

        def later(db):
            db.execute("DELETE FROM app.rates WHERE zone='West'")

        final = "SELECT row_key, value FROM mw.final_outputs WHERE workflow='settle'"
        async with running(mz, app, 2, extra=later) as db:
            await wait(db, MISSING, [("settle", "A17", "settle", None, "@approve", "West")])
            assert not db.execute(final).fetchall()
            # A decision for null has been made, so this does not wait any longer.
            db.execute("INSERT INTO app.rates VALUES ('West',4)")
            await wait(db, final, [("A17", "approved None")])
            await wait(db, MISSING, [])

    asyncio.run(run())
