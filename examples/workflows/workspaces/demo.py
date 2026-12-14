"""Cancel one trial and promote another before its 90-day deadline."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.workspaces.app import app


def setup(db):
    db.execute("CREATE TABLE app.changes(workspace text, revision int, plan text)")
    db.execute("""
        CREATE VIEW app.subscriptions AS
        SELECT DISTINCT ON (workspace) workspace, plan
        FROM app.changes ORDER BY workspace, revision DESC
    """)


async def main():
    async with sandbox(app, setup) as demo:
        demo.db.execute("INSERT INTO app.changes VALUES ('alpha',1,'trial'),('beta',1,'trial')")
        receipts = await demo.outputs()
        assert set(receipts) == {"access:alpha", "access:beta"}
        assert demo.rows("SELECT count(*) FROM confirmed WHERE kind='maintain'") == [(2,)]
        demo.db.execute("INSERT INTO app.changes VALUES ('alpha',2,'paid'),('beta',2,'closed')")
        await demo.expect({"access:alpha": receipts["access:alpha"], "access:beta": None})
        demo.db.execute("INSERT INTO app.changes VALUES ('alpha',3,'closed')")
        await demo.expect({"access:alpha": None, "access:beta": None})
        assert demo.rows("SELECT subkey,result::jsonb FROM confirmed WHERE target IS NOT NULL") == [
            ("alpha", receipts["access:alpha"])
        ]
        assert demo.rows("SELECT kind,count(*) FROM operation_history GROUP BY kind ORDER BY kind") == [
            ("maintain", 3),
            ("promote", 1),
        ]
        print("Alpha kept its original receipt. Only beta was removed.")


if __name__ == "__main__":
    asyncio.run(main())
