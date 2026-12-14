"""Read an ordered transcript across restart, retry and a separate conversation."""

import asyncio

from examples.agents import provider
from examples.agents.mailbox.app import app
from examples.sandbox import sandbox
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)


async def main():
    async with sandbox(app, setup) as demo:
        await journal.append(demo.db, "alice", "a", "My project is CEDAR-27. Repeat its name.")
        # Each committed response stays independently addressable. The workflow
        # output supplies the current answer, while the view supplies the history.
        demo.db.execute("""
            CREATE VIEW app.transcript AS
            SELECT target::jsonb -> 'message' ->> 'stream' AS stream,
                   (target::jsonb -> 'message' ->> 'ordinal')::bigint AS ordinal,
                   target::jsonb -> 'message' ->> 'body' AS question,
                   target::jsonb -> 'answer' ->> 'text' AS answer
            FROM mw.confirmed
            WHERE action = 'post_reply' AND kind = 'commit'
        """)
        demo.db.execute("CREATE INDEX transcript_idx ON app.transcript (stream, ordinal)")
        first = (await demo.outputs())["thread:alice"]
        assert "CEDAR-27" in first
        print("First reply", first)

        await demo.restart(app)
        # Request IDs belong to a stream. The duplicate Alice request after
        # restart recovers the original position without another generation.
        await journal.append(demo.db, "bob", "a", "My project is LILAC-53. Repeat its name.")
        await journal.append(demo.db, "alice", "b", "What is the name of my project?")
        retry = await journal.append(demo.db, "alice", "b", "What is the name of my project?")
        assert retry == 2
        replies = await demo.outputs()
        assert "CEDAR-27" in replies["thread:alice"] and "LILAC-53" in replies["thread:bob"]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(3,)]
        assert demo.rows("SELECT stream, ordinal, answer FROM app.transcript ORDER BY stream, ordinal") == [
            ("alice", 1, first),
            ("alice", 2, replies["thread:alice"]),
            ("bob", 1, replies["thread:bob"]),
        ]
        print("After worker replacement", replies)


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
