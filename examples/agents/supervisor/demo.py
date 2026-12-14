"""Run a support supervisor and its billing specialist with OpenAI."""

import asyncio

from examples.agents import provider
from examples.agents.supervisor.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.tickets(id text,ticket text,account text,region text)")
    db.execute("CREATE TABLE app.balances(id text,overdue bool)")
    db.execute("CREATE TABLE app.reports(rev int,severity int)")
    db.execute("CREATE TABLE app.grants(rev int,allowed bool)")
    db.execute("CREATE VIEW app.access AS SELECT 'customer' AS id,allowed FROM app.grants ORDER BY rev DESC LIMIT 1")
    db.execute("CREATE VIEW app.incidents AS SELECT 'west' AS id,severity FROM app.reports ORDER BY rev DESC LIMIT 1")
    with db.transaction():
        db.execute("INSERT INTO app.balances VALUES ('customer',false)")
        db.execute("INSERT INTO app.reports VALUES (0,1)")
        db.execute("INSERT INTO app.grants VALUES (0,true)")
        db.execute("INSERT INTO app.tickets VALUES ('t1','t1','customer','west')")


async def main():
    async with sandbox(app, setup) as demo:

        async def check(urgent, status, holds):
            await demo.expect({"regional:west": {"urgent": urgent}, "support:t1": status})
            assert demo.rows("SELECT count(*) FROM confirmed WHERE target IS NOT NULL") == [(holds,)]
            print("Ticket", status, "with", holds, "active holds")

        await check(False, "clear", 0)
        demo.db.execute("INSERT INTO app.reports VALUES (1,4)")
        await check(True, "held", 1)
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(6,)]
        demo.db.execute("INSERT INTO app.grants VALUES (1,false)")
        await check(True, "restricted", 0)
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(6,)]


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
