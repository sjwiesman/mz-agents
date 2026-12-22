"""Wait for a better rate, overdraw, sit out the cooldown and miss a deadline."""

import asyncio
from datetime import UTC, datetime, timedelta

from examples.sandbox import sandbox
from examples.workflows.payments.app import app


def setup(db):
    db.execute("CREATE TABLE app.accounts (name text, pence int)")
    db.execute("CREATE TABLE app.rates (pair text, cents int)")
    db.execute("CREATE TABLE app.payments (id text, payer text, pence int, at_most int, pay_by text)")
    db.execute("INSERT INTO app.accounts VALUES ('ann', 10000)")
    db.execute("INSERT INTO app.rates VALUES ('GBP/EUR', 125)")


async def main():
    async with sandbox(app, setup) as demo, asyncio.timeout(90):

        def send(name, pence, at_most, seconds=60):
            pay_by = datetime.now(UTC) + timedelta(seconds=seconds)
            demo.db.execute(
                "INSERT INTO app.payments VALUES (%s,'ann',%s,%s,%s)", (name, pence, at_most, pay_by.isoformat())
            )

        async def until(query, expected):
            while demo.rows(query) != expected:
                await asyncio.sleep(0.05)

        async def result(name, expected):
            while not (found := dict(demo.rows("SELECT row_key, value FROM final_outputs")).get(name)):
                await asyncio.sleep(0.05)
            assert found == expected, (name, found)
            print(name, found)

        send("rent", 4000, at_most=120)
        await until(
            "SELECT row_key, reason, name FROM waiting_requests", [("rent", "field", "app.rates.cents/GBP/EUR")]
        )
        print("rent waits for the rate")
        # A payment that waits for a rate ties up no money.
        send("food", 5000, at_most=130)
        await result("food", "paid")
        demo.db.execute("UPDATE app.rates SET cents = 118")
        await result("rent", "paid")

        send("car", 9000, at_most=130)
        await result("car", "not paid")
        send("tea", 500, at_most=130)
        await result("tea", "not paid")
        assert demo.rows("SELECT counter_key, n FROM counter_values") == [("ann", 1)]
        await until("SELECT * FROM counter_values", [])
        print("The cooldown is over")
        send("tea again", 500, at_most=130)
        await result("tea again", "paid")

        send("holiday", 300, at_most=100, seconds=2)
        await result("holiday", "not paid")
        assert demo.rows("SELECT available FROM pool_balances") == [(500,)]


if __name__ == "__main__":
    asyncio.run(main())
