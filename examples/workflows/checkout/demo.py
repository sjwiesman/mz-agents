"""Restock a backorder, promote its hold and decline an order that exceeds credit."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.checkout.app import Cart, app


def setup(db):
    db.execute("CREATE TABLE app.receipts(sku text, units bigint)")
    db.execute("CREATE VIEW app.inventory AS SELECT sku, sum(units) AS units FROM app.receipts GROUP BY sku")
    db.execute("CREATE INDEX ON app.inventory (sku)")
    db.execute("CREATE TABLE app.limits(buyer text, credit_cents bigint)")
    db.execute("CREATE VIEW app.accounts AS SELECT * FROM app.limits")
    db.execute("CREATE INDEX ON app.accounts (buyer)")
    db.execute("CREATE TABLE app.revisions(id text, revision bigint, cart jsonb, paid bool)")
    db.execute("""
        CREATE VIEW app.orders AS
        SELECT DISTINCT ON (id) id, cart, paid FROM app.revisions
        ORDER BY id, revision DESC
    """)
    db.execute("CREATE INDEX ON app.orders (id)")
    db.execute("INSERT INTO app.receipts VALUES ('drive',1),('cable',4)")
    db.execute("INSERT INTO app.limits VALUES ('acme',10000)")


async def main():
    async with sandbox(app, setup, workers=2) as demo:

        def order(cart, *, paid=False):
            demo.db.execute(
                "INSERT INTO app.revisions VALUES (%s,%s,%s::jsonb,%s)",
                (cart.id, 2 if paid else 1, cart.model_dump_json(), paid),
            )

        def room():
            return dict(demo.rows("SELECT partition_key, available FROM capacity_usage"))

        async def expect(key, status):
            async with asyncio.timeout(45):
                while demo.db.execute("SELECT value FROM workflow_outputs WHERE row_key=%s", (key,)).fetchone() != (
                    status,
                ):
                    await asyncio.sleep(0.1)
            print(key, status, room())

        cart = Cart(id="A", buyer="acme", lines={"drive": 2, "cable": 1}, total_cents=8000)
        order(cart)
        await expect("A", "backordered")
        assert room() == {"drive": 1, "cable": 4, "acme": 10000}

        demo.db.execute("INSERT INTO app.receipts VALUES ('drive',3)")
        await expect("A", "reserved")
        after = {"drive": 2, "cable": 3, "acme": 2000}
        assert room() == after

        order(cart, paid=True)
        await expect("A", "confirmed")
        assert room() == after

        order(Cart(id="B", buyer="acme", lines={"drive": 1}, total_cents=4000), paid=True)
        await expect("B", "declined")
        assert room() == after


if __name__ == "__main__":
    asyncio.run(main())
