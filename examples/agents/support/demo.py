"""Four tickets. One is over the order's price, one has a closed card and one has to wait for tokens."""

import asyncio

from examples.agents.support.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.tickets (id text, team text, order_id text, text text)")
    db.execute("CREATE INDEX ON app.tickets (id)")
    db.execute("CREATE TABLE app.orders (id text, cents int, card text)")
    db.execute("CREATE INDEX ON app.orders (id)")
    db.execute("CREATE TABLE app.teams (team text, tokens bigint)")
    db.execute("CREATE INDEX ON app.teams (team)")
    db.execute("INSERT INTO app.orders VALUES ('O1', 900, 'visa'), ('O2', 500, 'closed'), ('O3', 300, 'visa')")
    db.execute("INSERT INTO app.teams VALUES ('west', 1000000), ('east', 0)")


async def main():
    async with sandbox(app, setup) as demo:
        demo.db.execute("INSERT INTO app.tickets VALUES ('T1', 'west', 'O1', 'I want a refund of 1200 cents')")
        first = {"handle:T1": "card"}
        await demo.expect(first)
        assert demo.rows("SELECT target::jsonb -> 'cents' FROM confirmed WHERE action = 'refund'") == [(900,)]
        print("The model asked for 1200 cents. The tool allowed 900.")

        demo.db.execute("""
            INSERT INTO app.tickets VALUES
                ('T2', 'west', 'O2', 'Please refund 500 cents'), ('T3', 'west', 'O3', 'Where is my parcel?')
        """)
        second = {**first, "handle:T2": "credit", "handle:T3": "with a person"}
        await demo.expect(second)
        print("The card of T2 is closed, so it got credit. T3 is not about money.")

        demo.db.execute("INSERT INTO app.tickets VALUES ('T5', 'west', 'O1', 'I want a refund of 900 cents')")
        third = {**second, "handle:T5": "with a person"}
        await demo.expect(third)
        assert demo.rows("SELECT count(*) FROM operation_history WHERE action = 'refund'") == [(2,)]
        print("O1 was already refunded. A second ticket for it goes to a person.")

        demo.db.execute("INSERT INTO app.tickets VALUES ('T4', 'east', 'O3', 'Please refund 300 cents')")
        async with asyncio.timeout(60):
            while not (rows := demo.rows("SELECT action, name, needs FROM waiting_requests")):
                await asyncio.sleep(0.05)
        await demo.expect(third)
        print("East has no tokens left, so its question waits:", rows)
        demo.db.execute("UPDATE app.teams SET tokens = 1000000 WHERE team = 'east'")
        await demo.expect({**third, "handle:T4": "card"})


if __name__ == "__main__":
    asyncio.run(main())
