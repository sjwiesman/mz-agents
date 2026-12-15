"""Book an order, reprice a pending trade, and let an unanswered review expire."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.trading import app as trading
from mz_workflows.runtime.approvals import respond
from mz_workflows.runtime.prefix import connect, submit


def setup(db):
    trading.setup(db)
    db.execute("INSERT INTO app.instruments VALUES ('ABC','ABC',1,100,40,5000)")
    db.execute("INSERT INTO app.marks VALUES ('ABC',1,1)")


async def main():
    async with sandbox(trading.app, setup, workers=2) as demo, await connect(demo.db.info.dsn) as reviewer:

        def balances():
            return dict(demo.rows("SELECT partition_key, available FROM capacity_usage"))

        async def expect(key, value):
            async with asyncio.timeout(45):
                while demo.db.execute(
                    "SELECT value->>'status' FROM final_outputs WHERE row_key=%s", (key,)
                ).fetchone() != (value,):
                    await asyncio.sleep(0.1)
            print(key, value, balances())

        await submit(reviewer, trading.order("A", "ABC", 20))
        await expect("A", "booked")
        await submit(reviewer, trading.order("B", "ABC", 50))
        async with asyncio.timeout(45):
            while not (pending := demo.rows("SELECT approval_id FROM approvals WHERE status='pending'")):
                await asyncio.sleep(0.1)
        assert balances() == {"ABC/buy": 30, "ABC/sell": 120}
        print("B awaits approval. Only its buy side is reserved.", balances())

        demo.db.execute("INSERT INTO app.marks VALUES ('ABC',2,2)")
        async with asyncio.timeout(45):
            while balances()["ABC/buy"] != 10:
                await asyncio.sleep(0.1)
        # Approval honors the original admission even when the mark has risen.
        await respond(reviewer, pending[0][0], approved=True, reviewer="risk-desk")
        await expect("B", "booked")
        assert balances() == {"ABC/buy": -40, "ABC/sell": 240}

        await submit(reviewer, trading.order("C", "ABC", 1))
        await expect("C", "insufficient")
        await submit(reviewer, trading.order("D", "ABC", -25))
        await expect("D", "expired")
        assert balances() == {"ABC/buy": -40, "ABC/sell": 240}


if __name__ == "__main__":
    asyncio.run(main())
