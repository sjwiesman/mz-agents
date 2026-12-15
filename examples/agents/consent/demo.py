"""One customer opts out while three programs have outreach pending. A second customer has already accepted."""

import asyncio

from examples.agents import provider
from examples.agents.consent.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("""
        CREATE TABLE app.accounts (
            customer text, plan text, renews_in_days int, seats_paid int, seats_active int, notes text
        )
    """)
    db.execute("CREATE TABLE app.preferences (customer text, revision int, marketing bool)")
    db.execute("CREATE TABLE app.complaints (complaint text, customer text)")
    db.execute("CREATE TABLE app.resolutions (complaint text)")
    # A customer without a recorded preference has not opted in. An open complaint stops all contact.
    db.execute("""
        CREATE VIEW app.contact_policy AS
        WITH latest AS (
            SELECT DISTINCT ON (customer) customer, marketing
            FROM app.preferences ORDER BY customer, revision DESC
        ), open AS (
            SELECT DISTINCT customer FROM app.complaints c
            WHERE NOT EXISTS (SELECT 1 FROM app.resolutions r WHERE r.complaint = c.complaint)
        )
        SELECT a.customer,
               coalesce(l.marketing, false) AND o.customer IS NULL AS marketing,
               o.customer IS NULL AS service
        FROM app.accounts a LEFT JOIN latest l USING (customer) LEFT JOIN open o USING (customer)
    """)
    db.execute("CREATE INDEX policy_idx ON app.contact_policy (customer)")
    db.execute("""
        CREATE VIEW app.renewals AS
        SELECT customer, plan, notes FROM app.accounts
        WHERE renews_in_days <= 30 AND seats_active * 2 < seats_paid
    """)
    db.execute("CREATE INDEX renewal_idx ON app.renewals (customer)")
    db.execute("CREATE TABLE app.cancellation_requests (customer text, reason text)")
    db.execute("CREATE VIEW app.cancellations AS SELECT DISTINCT * FROM app.cancellation_requests")
    db.execute("CREATE INDEX cancellation_idx ON app.cancellations (customer)")
    db.execute("CREATE TABLE app.offer_responses (customer text, kind text)")
    db.execute("CREATE VIEW app.acceptances AS SELECT DISTINCT * FROM app.offer_responses")
    db.execute("CREATE INDEX acceptance_idx ON app.acceptances (customer)")
    db.execute("CREATE TABLE app.tickets (ticket text, customer text, status text)")
    db.execute("""
        CREATE VIEW app.closed_tickets AS SELECT ticket, customer FROM app.tickets WHERE status = 'closed'
    """)
    db.execute("CREATE INDEX ticket_idx ON app.closed_tickets (ticket)")

    # Five hundred healthy customers match no business event and start no work.
    db.execute("""
        INSERT INTO app.accounts
        SELECT 'H' || n, 'team', 200, 10, 9, '' FROM generate_series(1, 500) n
    """)
    db.execute("INSERT INTO app.preferences SELECT 'H' || n, 1, true FROM generate_series(1, 500) n")
    db.execute("""
        INSERT INTO app.accounts VALUES
            ('C1', 'business', 21, 40, 11,
             'Admin asked twice how to connect SSO. Champion left in October. Finance asked for an annual quote.'),
            ('C2', 'team', 180, 10, 8, '')
    """)
    db.execute("INSERT INTO app.preferences VALUES ('C1', 1, true), ('C2', 1, true)")
    db.execute("""
        INSERT INTO app.cancellation_requests VALUES
            ('C1', 'The renewal quote is 40% higher than last year and we cannot justify the cost.'),
            ('C2', 'We are between projects and nobody has logged in for a month.')
    """)
    db.execute("INSERT INTO app.tickets VALUES ('T7', 'C1', 'closed'), ('T8', 'H3', 'open')")


async def main():
    async with sandbox(app, setup) as demo:

        def pending(customer):
            # One query answers what every program is doing for a customer right now.
            return sorted(
                demo.db.execute(
                    """
                    SELECT action, kind FROM confirmed
                    WHERE target IS NOT NULL AND target::jsonb->>'customer' = %s
                    """,
                    (customer,),
                ).fetchall()
            )

        def calls():
            return demo.rows("SELECT count(*) FROM answer_heads")[0][0]

        def states(outputs):
            return {owner: value["state"] for owner, value in outputs.items()}

        def opt(customer, revision, marketing):
            demo.db.execute("INSERT INTO app.preferences VALUES (%s, %s, %s)", (customer, revision, marketing))

        initial = await demo.outputs()
        assert states(initial) == {
            "renew:C1": "queued",
            "retain:C1": "offered",
            "retain:C2": "offered",
            "follow_up:T7": "scheduled",
        }
        assert initial["retain:C1"]["detail"] == "discount" and initial["retain:C2"]["detail"] == "pause"
        assert pending("C1") == [("offer", "maintain"), ("outreach", "maintain"), ("survey", "maintain")]
        assert calls() == 3
        print("Three model calls for 502 customers. C1 has a renewal call, a discount and a survey pending.")

        demo.db.execute("INSERT INTO app.offer_responses VALUES ('C2', 'pause')")
        accepted = await demo.outputs()
        assert accepted["retain:C2"]["state"] == "accepted"
        assert pending("C2") == [("offer", "promote")]
        print("C2 accepts the pause. The hold becomes a commitment.")

        opt("C1", 2, False)
        opted_out = await demo.outputs()
        assert states(opted_out) == {
            "renew:C1": "suppressed",
            "retain:C1": "suppressed",
            "retain:C2": "accepted",
            "follow_up:T7": "scheduled",
        }
        assert pending("C1") == [("survey", "maintain")] and calls() == 3
        print("C1 opts out of marketing. The renewal call and discount are cancelled. The service survey stays.")

        demo.db.execute("INSERT INTO app.complaints VALUES ('K1', 'C1'), ('K2', 'C2')")
        complaint = await demo.outputs()
        assert set(states(complaint).values()) == {"suppressed"}
        assert pending("C1") == [] and pending("C2") == [("offer", "promote")] and calls() == 3
        print("Complaints stop all contact. C2's accepted pause is a contract, so it stays.")

        with demo.db.transaction():
            demo.db.execute("INSERT INTO app.resolutions VALUES ('K1')")
            opt("C1", 3, True)
        restored = await demo.outputs()
        assert {k: v for k, v in restored.items() if k != "retain:C2"} == {
            k: v for k, v in initial.items() if k != "retain:C2"
        }
        assert pending("C1") == [("offer", "maintain"), ("outreach", "maintain"), ("survey", "maintain")]
        assert calls() == 3
        print("C1 opts back in. All three programs resume with the original model answers.")

        # A release is a settled maintain operation without a target.
        released = demo.rows("""
            SELECT action, count(*) FROM operation_history
            WHERE status = 'result' AND target IS NULL GROUP BY action ORDER BY action
        """)
        assert released == [("offer", 1), ("outreach", 1), ("survey", 1)], released
        print("One cancellation per program. Zero model calls after the first three.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
