"""Move an exhibit, change the featured collection, then edit the abandoned branch."""

import asyncio

from examples.agents import provider
from examples.agents.catalog.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.guides(museum text)")
    db.execute("CREATE TABLE app.changes(entry_id text, revision int, kind text, content text)")
    db.execute("""
        CREATE VIEW app.entries AS
        SELECT DISTINCT ON (entry_id) entry_id, kind, content
        FROM app.changes ORDER BY entry_id, revision DESC
    """)
    db.execute("""
        INSERT INTO app.changes VALUES
            ('city/featured',1,'link','maps'),
            ('city/maps',1,'room','A12'),
            ('city/prints',1,'room','C20')
    """)
    db.execute("INSERT INTO app.guides VALUES ('city')")


async def main():
    async with sandbox(app, setup) as demo:

        async def check(room, total):
            await demo.expect({"directions:city": {"room": room}})
            assert demo.rows("SELECT count(*) FROM answer_heads") == [(total,)]
            print(f"Featured exhibit in {room}. {total} cumulative model answers.")

        await check("A12", 3)
        demo.db.execute("INSERT INTO app.changes VALUES ('city/maps',2,'room','B07')")
        await check("B07", 4)
        demo.db.execute("INSERT INTO app.changes VALUES ('city/featured',2,'link','prints')")
        await check("C20", 6)

        previous = demo.rows("SELECT eid FROM latest")
        demo.db.execute("INSERT INTO app.changes VALUES ('city/maps',3,'room','D16')")
        await check("C20", 6)
        assert demo.rows("SELECT eid FROM latest") == previous
        print("Moving the old exhibit no longer affects the guide.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
