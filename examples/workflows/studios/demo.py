"""Switch the winner, pause a refresh, then publish an authoritative empty schedule."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.studios.app import app


def setup(db):
    db.execute("CREATE TABLE app.requests(batch int, studio text, team text, priority int)")
    db.execute("CREATE TABLE app.refreshes(revision int, batch int, ready bool)")
    db.execute("""
        CREATE VIEW app.coverage AS
        SELECT batch, ready FROM app.refreshes ORDER BY revision DESC LIMIT 1
    """)
    # The studio key stays stable through replacement. Team breaks ties.
    db.execute("""
        CREATE VIEW app.winners AS
        SELECT DISTINCT ON (studio) studio, team
        FROM app.requests JOIN app.coverage USING (batch)
        ORDER BY studio, priority DESC, team
    """)


async def main():
    async with sandbox(app, setup) as demo:
        db = demo.db
        db.execute("INSERT INTO app.requests VALUES (1,'A','jazz',5), (1,'A','folk',4)")
        db.execute("INSERT INTO app.refreshes VALUES (1,1,true)")
        await demo.expect({"schedule:A": "jazz"})

        db.execute("INSERT INTO app.refreshes VALUES (2,2,false)")
        await demo.expect({"schedule:A": "jazz"}, invalid=("schedule:A",))
        assert demo.rows("SELECT result::jsonb FROM confirmed") == [("jazz",)]
        print("Empty refresh still loading. Jazz keeps its reservation, but the output is stale.")

        db.execute("INSERT INTO app.requests VALUES (2,'A','jazz',5), (2,'A','folk',6)")
        db.execute("INSERT INTO app.refreshes VALUES (3,2,true)")
        await demo.expect({"schedule:A": "folk"})
        print("Folk takes the same slot in a single replacement.")

        db.execute("INSERT INTO app.refreshes VALUES (4,3,true)")
        await demo.expect({})
        assert demo.rows("""
            SELECT seq, previous::jsonb ->> 'team', target::jsonb ->> 'team'
            FROM operation_history ORDER BY seq
        """) == [(1, None, "jazz"), (2, "jazz", "folk"), (3, "folk", None)]
        print("A complete empty snapshot releases the reservation.")


if __name__ == "__main__":
    asyncio.run(main())
