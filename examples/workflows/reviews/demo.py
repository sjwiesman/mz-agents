"""Escalate a review and accept only the first vote on the current assignment."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.reviews.app import app


def setup(db):
    # The review service publishes changes in ticket order. Assignments and
    # votes share that order. The assignment's position is its generation.
    db.execute("""
        CREATE TABLE app.assignments (
            ticket text, generation bigint, reviewer text, remind_at text
        )
    """)
    db.execute("""
        CREATE TABLE app.votes (
            ticket text, ordinal bigint, request_id text, reviewer text, generation bigint, verdict text
        )
    """)
    # Judge each vote at its own position. Looking up today's assignment
    # here could invalidate a closed ticket when a late handoff arrives.
    db.execute("""
        CREATE VIEW app.decisions AS
        SELECT DISTINCT ON (v.ticket) v.*
        FROM app.votes v
        JOIN app.assignments a USING (ticket, generation, reviewer)
        WHERE v.verdict IN ('approve', 'reject')
          AND a.generation < v.ordinal
          AND NOT EXISTS (
              SELECT 1 FROM app.assignments newer
              WHERE newer.ticket = v.ticket
                AND newer.generation > a.generation
                AND newer.generation < v.ordinal
          )
        ORDER BY v.ticket, v.ordinal
    """)
    db.execute("CREATE INDEX decision_idx ON app.decisions (ticket)")
    db.execute("""
        CREATE VIEW app.inbox AS
        SELECT DISTINCT ON (ticket) *
        FROM app.assignments a
        WHERE NOT EXISTS (SELECT 1 FROM app.decisions d WHERE d.ticket = a.ticket)
        ORDER BY ticket, generation DESC
    """)
    db.execute("CREATE INDEX inbox_idx ON app.inbox (reviewer, ticket)")


async def main():
    async with sandbox(app, setup) as demo:
        demo.db.execute("INSERT INTO app.assignments VALUES ('museum/2', 1, 'Ana', '2100-01-01T00:00:00Z')")
        await demo.expect({})
        assert demo.rows("SELECT ticket, generation FROM app.inbox WHERE reviewer = 'Ana'") == [("museum/2", 1)]

        demo.db.execute("INSERT INTO app.assignments VALUES ('museum/2', 2, 'Bo', '2000-01-01T00:00:00Z')")
        demo.db.execute("""
            INSERT INTO app.votes VALUES
                ('museum/2', 3, 'late', 'Ana', 1, 'approve'),
                ('museum/2', 4, 'wrong', 'Ana', 2, 'reject')
        """)
        # The receipt holds the joined key of ticket and generation, where `/`
        # inside a part is escaped as `~1`. The owner uses the ticket as is.
        await demo.expect({"remind:museum/2": "sent/museum~12/2"})
        assert demo.rows("SELECT reviewer, generation FROM app.inbox") == [("Bo", 2)]
        assert not demo.rows("SELECT * FROM app.decisions")
        print("The first timer was withdrawn. Only Bo got a reminder.")

        demo.db.execute("""
            INSERT INTO app.votes VALUES
                ('museum/2', 5, 'vote', 'Bo', 2, 'approve'),
                ('museum/2', 5, 'vote', 'Bo', 2, 'approve'),
                ('museum/2', 6, 'change', 'Bo', 2, 'reject')
        """)
        demo.db.execute("INSERT INTO app.assignments VALUES ('museum/2', 7, 'Ana', '2000-01-01T00:00:00Z')")
        await demo.expect({})
        assert not demo.rows("SELECT * FROM app.inbox")
        assert demo.rows("SELECT request_id, verdict FROM app.decisions") == [("vote", "approve")]
        assert demo.rows("SELECT target::jsonb ->> 'reviewer' FROM operation_history") == [("Bo",)]
        print("The first valid decision closed the ticket. Later routing could not reopen it.")


if __name__ == "__main__":
    asyncio.run(main())
