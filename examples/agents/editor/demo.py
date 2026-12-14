"""Simulate a reviewer racing a correction and approving an exact replacement draft."""

import asyncio

from examples.agents import provider
from examples.agents.editor.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.requests(story text, edition int)")
    db.execute("CREATE TABLE app.copy(story text, revision int, body text)")
    db.execute("CREATE TABLE app.votes(story text, edition int, revision int, title text, approved bool, seq int)")
    db.execute("""
        CREATE VIEW app.editions AS
        SELECT DISTINCT ON (story) * FROM app.requests ORDER BY story, edition DESC
    """)
    db.execute("""
        CREATE VIEW app.stories AS
        SELECT DISTINCT ON (story) * FROM app.copy ORDER BY story, revision DESC
    """)
    db.execute("""
        CREATE VIEW app.reviews AS
        SELECT DISTINCT ON (story) * FROM app.votes ORDER BY story, seq DESC
    """)
    db.execute("INSERT INTO app.copy VALUES ('museum',1,'The city museum opens the ceramics exhibit on Friday.')")
    db.execute("INSERT INTO app.requests VALUES ('museum',1)")


async def main():
    async with sandbox(app, setup) as demo:

        def approve(draft, seq):
            demo.db.execute(
                "INSERT INTO app.votes VALUES (%s,%s,%s,%s,true,%s)",
                (draft["story"], draft["edition"], draft["revision"], draft["title"], seq),
            )

        first = (await demo.outputs())["desk:museum"]
        assert first["status"] == "needs review"
        print("Submitted for review", first["draft"]["title"])
        with demo.db.transaction():
            approve(first["draft"], 1)
            demo.db.execute("INSERT INTO app.copy VALUES ('museum',2,'The city museum moves the opening to Monday.')")
        await demo.expect({"desk:museum": {**first, "status": "stale"}})
        assert not demo.rows("SELECT * FROM operation_history")
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(1,)]
        print("Correction and approval arrived together. The reviewed draft stayed frozen and unpublished.")

        demo.db.execute("INSERT INTO app.requests VALUES ('museum',2)")
        second = (await demo.outputs())["desk:museum"]
        assert second["status"] == "needs review" and second["draft"]["revision"] == 2
        approve(second["draft"], 2)
        await demo.expect({"desk:museum": {**second, "status": "published/museum/2"}})
        assert demo.rows("SELECT target::jsonb FROM operation_history") == [(second["draft"],)]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(2,)]
        print("Published the approved second edition", second["draft"]["title"])


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
