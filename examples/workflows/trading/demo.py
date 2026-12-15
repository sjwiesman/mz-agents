"""Book an order, reprice a pending trade, and let an unanswered review expire."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.trading.app import app
from mz_workflows.runtime.approvals import respond
from mz_workflows.runtime.prefix import connect


def setup(db):
    db.execute("CREATE TABLE app.marks(symbol text, revision bigint, price bigint)")
    db.execute("""
        CREATE VIEW app.market AS
        SELECT DISTINCT ON (symbol) symbol, price FROM app.marks ORDER BY symbol, revision DESC
    """)
    db.execute("CREATE INDEX ON app.market(symbol)")
    db.execute("""
        CREATE VIEW app.limits AS
        SELECT symbol || side AS side, price, 100 AS ceiling
        FROM app.market CROSS JOIN (VALUES ('/buy'), ('/sell')) AS sides(side)
    """)
    db.execute("CREATE INDEX ON app.limits(side)")
    db.execute("CREATE TABLE app.requests(id text, symbol text, quantity bigint, window_ms bigint)")
    db.execute("""
        CREATE VIEW app.trades AS
        SELECT id, symbol, quantity,
               CASE WHEN abs(quantity) * price > 40 THEN window_ms END AS review_ms
        FROM app.requests JOIN app.market USING (symbol)
    """)
    db.execute("CREATE INDEX ON app.trades(id)")
    db.execute("INSERT INTO app.marks VALUES ('ABC',1,1)")


async def main():
    async with sandbox(app, setup, workers=2) as demo, await connect(demo.db.info.dsn) as reviewer:

        def balances():
            return dict(demo.rows("SELECT partition_key, available FROM capacity_usage"))

        async def expect(key, value):
            async with asyncio.timeout(45):
                while demo.db.execute("SELECT value FROM final_outputs WHERE row_key=%s", (key,)).fetchone() != (
                    value,
                ):
                    await asyncio.sleep(0.1)
            print(key, value, balances())

        demo.db.execute("INSERT INTO app.requests VALUES ('A','ABC',20,60000)")
        await expect("A", "booked")
        demo.db.execute("INSERT INTO app.requests VALUES ('B','ABC',50,60000)")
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

        demo.db.execute("INSERT INTO app.requests VALUES ('C','ABC',1,60000)")
        await expect("C", "insufficient")
        demo.db.execute("INSERT INTO app.requests VALUES ('D','ABC',-25,1500)")
        await expect("D", "expired")
        assert balances() == {"ABC/buy": -40, "ABC/sell": 240}


if __name__ == "__main__":
    asyncio.run(main())
