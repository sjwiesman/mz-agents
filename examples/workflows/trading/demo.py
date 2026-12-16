"""Book an order, reprice a pending trade, and let an unanswered review expire."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.trading import app as trading, schema


def setup(db):
    schema.simulate(db, "scripted.sql")


async def main():
    async with sandbox(trading.app, setup, workers=2) as demo:

        def place(key, quantity):
            demo.db.execute("INSERT INTO sim.orders (id, symbol, quantity) VALUES (%s, 'ABC', %s)", (key, quantity))

        def balances():
            return dict(
                demo.rows(
                    "SELECT CASE WHEN source='app.limits' THEN partition_key ELSE source END, available "
                    "FROM capacity_usage"
                )
            )

        async def expect(key, value):
            async with asyncio.timeout(45):
                while demo.db.execute(
                    "SELECT value->>'status' FROM final_outputs WHERE row_key=%s", (key,)
                ).fetchone() != (value,):
                    await asyncio.sleep(0.1)
            print(key, value, balances())

        place("A", 20)
        await expect("A", "booked")
        place("B", 50)
        async with asyncio.timeout(45):
            while not (pending := demo.rows("SELECT review_id FROM mw.pending_decisions WHERE workflow='book'")):
                await asyncio.sleep(0.1)
        assert balances() == {"ABC/buy": 30, "ABC/sell": 120, "orders_per_minute": 1}
        print("B awaits approval. Its buy side and one order slot are reserved.", balances())

        demo.db.execute("INSERT INTO sim.ticks VALUES ('ABC',2,2)")
        async with asyncio.timeout(45):
            while balances()["ABC/buy"] != 10:
                await asyncio.sleep(0.1)
        # Approval honors the original admission even when the mark has risen.
        demo.db.execute("INSERT INTO sim.reviews VALUES (%s, 'vote-b', 'risk-desk', true, true)", (pending[0][0],))
        await expect("B", "booked")
        assert balances() == {"ABC/buy": -40, "ABC/sell": 240, "orders_per_minute": 1}

        place("C", 1)
        await expect("C", "insufficient")
        place("D", -25)
        await expect("D", "expired")
        assert balances() == {"ABC/buy": -40, "ABC/sell": 240, "orders_per_minute": 1}

        # D released the last slot. E can sell one share. F has plenty
        # of exposure room, but no more slots. Neither leg of F posts.
        place("E", -1)
        await expect("E", "booked")
        place("F", -1)
        await expect("F", "insufficient")
        assert balances() == {"ABC/buy": -38, "ABC/sell": 238, "orders_per_minute": 0}


if __name__ == "__main__":
    asyncio.run(main())
