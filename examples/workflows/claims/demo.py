"""Two workers compete for one seat. The first valid proposal wins."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.claims.app import app


def setup(db):
    db.execute("CREATE VIEW app.seats AS SELECT 'show-19/42'::text AS seat, 1 AS slots")
    db.execute("CREATE INDEX ON app.seats (seat)")
    db.execute("CREATE TABLE app.checkouts (id text, seat text, customer text)")
    # The upstream service owns immutable IDs. Exact retries collapse.
    db.execute("CREATE VIEW app.requests AS SELECT DISTINCT id, seat, customer FROM app.checkouts")
    db.execute("CREATE INDEX ON app.requests (id)")


async def main():
    async with sandbox(app, setup, workers=2) as demo:

        async def decisions(count):
            async with asyncio.timeout(60):
                while len(rows := demo.rows("SELECT row_key, value FROM final_outputs WHERE workflow='claim'")) < count:
                    await asyncio.sleep(0.05)
                return dict(rows)

        demo.db.execute("""
            INSERT INTO app.checkouts VALUES
                ('a', 'show-19/42', 'green'), ('b', 'show-19/42', 'blue')
        """)
        first = await decisions(2)
        assert sorted(first.values()) == ["lost", "won"]
        print("Two competing checkouts", first)

        demo.db.execute("""
            INSERT INTO app.checkouts VALUES
                ('a', 'show-19/42', 'green'), ('b', 'show-19/42', 'blue'),
                ('c', 'show-19/42', 'red')
        """)
        assert await decisions(3) == {**first, "c": "lost"}
        assert demo.rows("SELECT available FROM capacity_usage") == [(0,)]
        print("Both retries retain their answers. A third customer loses.")


if __name__ == "__main__":
    asyncio.run(main())
