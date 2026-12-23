"""Buy two of ten, then buy all eight remaining units without a sales ledger."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.warehouse.app import app, warehouse


def setup(db):
    db.execute("CREATE TABLE app.purchases (id text, sku text, units bigint)")
    db.execute("CREATE VIEW app.orders AS SELECT id, id AS order_id, sku, units FROM app.purchases")
    db.execute("CREATE INDEX ON app.orders (id)")


async def main():
    warehouse["drive"] = 10
    async with sandbox(app, setup, workers=2) as demo:
        for key, units, remaining in [("A", 2, 8), ("B", 8, 0), ("C", 1, 0)]:
            demo.db.execute("INSERT INTO app.purchases VALUES (%s, 'drive', %s)", (key, units))
            async with asyncio.timeout(60):
                while True:
                    result = demo.db.execute("SELECT value FROM workflow_outputs WHERE row_key=%s", (key,)).fetchone()
                    usage = demo.rows("SELECT pool_limit, used, available FROM pool_balances")
                    if result and usage == [(remaining, 0, remaining)]:
                        break
                    await asyncio.sleep(0.1)
            assert result[0] == ("declined" if key == "C" else "purchased")
            assert warehouse["drive"] == remaining
            print(key, result[0], "available", remaining, "outstanding", 0)


if __name__ == "__main__":
    asyncio.run(main())
