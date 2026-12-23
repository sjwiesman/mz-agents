"""A purchase waits for its price and then for its budget. The model answers once."""

import asyncio

from examples.agents.restock.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("""
        CREATE TABLE app.shortages (
            id text, team text, part text, units int, bulletin text, approved jsonb, ceiling int
        )
    """)
    db.execute("CREATE INDEX ON app.shortages (id)")
    db.execute("CREATE TABLE app.prices (part text, revision int, cents bigint, units bigint)")
    db.execute("""
        CREATE VIEW app.offers AS
        SELECT DISTINCT ON (part) part, cents, units FROM app.prices ORDER BY part, revision DESC
    """)
    db.execute("CREATE INDEX ON app.offers (part)")
    db.execute("CREATE TABLE app.budgets (team text, cents bigint)")
    db.execute("CREATE INDEX ON app.budgets (team)")
    db.execute("INSERT INTO app.prices VALUES ('R-200', 1, 150, 500), ('R-900', 1, 90, 500)")
    db.execute("INSERT INTO app.budgets VALUES ('press', 5000)")


async def main():
    async with sandbox(app, setup) as demo:

        async def waits_for(*names):
            query = "SELECT name FROM waiting_requests WHERE action = 'purchase' ORDER BY name"
            async with asyncio.timeout(60):
                while demo.rows(query) != [(name,) for name in names]:
                    await asyncio.sleep(0.05)
            print("S1 waits for", *names)

        def calls():
            return demo.rows("SELECT count(*) FROM answer_heads")[0][0]

        demo.db.execute("""
            INSERT INTO app.shortages VALUES
                ('S1', 'press', 'R-100', 50, 'R-100 is discontinued, use R-200, about 100 cents.', '["R-200"]', 130),
                ('S2', 'press', 'R-300', 50, 'R-300 is late, use R-900, about 90 cents.', '["R-310"]', 130),
                ('S3', 'press', 'R-400', 50, 'R-400 is late. No substitute.', '[]', 130)
        """)
        await waits_for("app.offers.cents/R-200", "spend/press")
        await demo.expect({"restock:S2": "needs a person", "restock:S3": "needs a person"})
        assert calls() == 5
        print("S2 asked for a part that is not approved, and S3 has no substitute.")

        # The price comes down, but 50 units at 120 cents need 6000 of the 5000 cents.
        demo.db.execute("INSERT INTO app.prices VALUES ('R-200', 2, 120, 500)")
        await waits_for("spend/press")
        demo.db.execute("UPDATE app.budgets SET cents = 7000 WHERE team = 'press'")
        await demo.expect({"restock:S1": "R-200", "restock:S2": "needs a person", "restock:S3": "needs a person"})
        assert calls() == 5
        assert demo.rows("SELECT used FROM pool_balances WHERE pool = 'spend'") == [(6000,)]
        print("Bought at 120 cents. The model still answered each case once.")


if __name__ == "__main__":
    asyncio.run(main())
