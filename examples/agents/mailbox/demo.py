"""Read an ordered transcript across a worker restart and duplicate delivery."""

import asyncio

from examples.agents import provider
from examples.agents.mailbox.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.incoming (conversation_id text, position bigint, body text)")
    # The chat service assigns a stable position within each conversation.
    db.execute("""
        CREATE VIEW app.messages AS
        SELECT DISTINCT conversation_id || '/' || position::text AS message_id,
               conversation_id, position, body
        FROM app.incoming
    """)
    db.execute("CREATE INDEX message_idx ON app.messages (message_id)")
    db.execute("CREATE VIEW app.conversations AS SELECT DISTINCT conversation_id FROM app.messages")
    db.execute("CREATE INDEX conversation_idx ON app.conversations (conversation_id)")


async def main():
    async with sandbox(app, setup) as demo:
        # Each confirmed post stays queryable even after the workflow returns a newer reply.
        demo.db.execute("""
            CREATE VIEW app.transcript AS
            SELECT target::jsonb -> 'message' ->> 'conversation_id' AS conversation_id,
                   (target::jsonb -> 'message' ->> 'position')::bigint AS position,
                   target::jsonb -> 'message' ->> 'body' AS question,
                   target::jsonb -> 'answer' ->> 'text' AS answer
            FROM mw.confirmed
            WHERE action = 'post_reply' AND kind = 'commit'
        """)
        demo.db.execute("CREATE INDEX transcript_idx ON app.transcript (conversation_id, position)")
        demo.db.execute("""
            INSERT INTO app.incoming VALUES
                ('alice', 1, 'What should I call the kickoff meeting for CEDAR-27?')
        """)
        first = (await demo.outputs())["thread:alice"]
        assert "CEDAR-27" in first
        print("First reply", first)

        await demo.restart(app)
        demo.db.execute("""
            INSERT INTO app.incoming VALUES
                ('bob', 1, 'Can you suggest a title for the LILAC-53 planning meeting?'),
                ('alice', 2, 'What was that project code again?'),
                ('alice', 2, 'What was that project code again?')
        """)
        replies = await demo.outputs()
        assert "CEDAR-27" in replies["thread:alice"] and "LILAC-53" in replies["thread:bob"]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(3,)]
        assert demo.rows("SELECT conversation_id, position, answer FROM app.transcript ORDER BY 1, 2") == [
            ("alice", 1, first),
            ("alice", 2, replies["thread:alice"]),
            ("bob", 1, replies["thread:bob"]),
        ]
        print("After worker replacement", replies)


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
