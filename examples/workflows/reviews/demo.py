"""Escalate a review and accept only the first vote on the current assignment."""

import asyncio
import json

from examples.sandbox import sandbox
from examples.workflows.reviews.app import app
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)
    # Each stream names an immutable edition. A trusted router can assign
    # it again. The position distinguishes two visits to the same reviewer.
    db.execute("""
        CREATE VIEW app.assignments AS
        SELECT stream AS ticket, ordinal AS generation,
               body::jsonb ->> 'reviewer' AS reviewer,
               -- Preserve the RFC 3339 offset expected by the SDK decoder.
               body::jsonb ->> 'remind_at' AS remind_at
        FROM journal.entries
        WHERE body::jsonb ->> 'kind' = 'assign'
    """)
    db.execute("""
        CREATE VIEW app.votes AS
        SELECT stream AS ticket, ordinal, request_id,
               body::jsonb ->> 'reviewer' AS reviewer,
               (body::jsonb ->> 'generation')::bigint AS generation,
               body::jsonb ->> 'kind' AS verdict
        FROM journal.entries
        WHERE body::jsonb ->> 'kind' IN ('approve', 'reject')
    """)
    # Judge each vote at its own position. Looking up today's assignment
    # here could invalidate a closed ticket when a late handoff arrives.
    db.execute("""
        CREATE VIEW app.decisions AS
        SELECT DISTINCT ON (v.ticket) v.*
        FROM app.votes v
        JOIN app.assignments a USING (ticket, generation, reviewer)
        WHERE a.generation < v.ordinal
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
        # The application authenticates the actor, authorizes routing and
        # validates event bodies before appending. These inputs are synthetic.
        async def record(request, kind, reviewer, **fields):
            body = json.dumps(dict(kind=kind, reviewer=reviewer, **fields), sort_keys=True)
            return await journal.append(demo.db, "museum/2", request, body)

        first = await record("route", "assign", "Ana", remind_at="2100-01-01T00:00:00Z")
        await demo.expect({})
        assert demo.rows("SELECT ticket, generation FROM app.inbox WHERE reviewer = 'Ana'") == [("museum/2", first)]

        second = await record("escalate", "assign", "Bo", remind_at="2000-01-01T00:00:00Z")
        await record("late", "approve", "Ana", generation=first)
        await record("wrong", "reject", "Ana", generation=second)
        await demo.expect({"remind:museum/2": f"sent/museum/2/{second}"})
        assert demo.rows("SELECT reviewer, generation FROM app.inbox") == [("Bo", second)]
        assert not demo.rows("SELECT * FROM app.decisions")
        print("The first timer was withdrawn. Only Bo got a reminder.")

        vote = await record("vote", "approve", "Bo", generation=second)
        assert await record("vote", "approve", "Bo", generation=second) == vote
        await record("change", "reject", "Bo", generation=second)
        await record("race", "assign", "Ana", remind_at="2000-01-01T00:00:00Z")
        await demo.expect({})
        assert not demo.rows("SELECT * FROM app.inbox")
        assert demo.rows("SELECT request_id, verdict FROM app.decisions") == [("vote", "approve")]
        assert demo.rows("SELECT target::jsonb ->> 'reviewer' FROM operation_history") == [("Bo",)]
        print("The first valid decision closed the ticket. Later routing could not reopen it.")


if __name__ == "__main__":
    asyncio.run(main())
