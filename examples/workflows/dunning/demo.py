"""Exercise a real timer, payment between reminders and a change to the live policy."""

import asyncio
from datetime import UTC, datetime, timedelta

from examples.sandbox import sandbox
from examples.workflows.dunning.app import app


def setup(db):
    db.execute("CREATE SCHEMA billing")
    db.execute("""
        CREATE TABLE billing.invoices (
            invoice_id text, revision int, customer_id text, amount_cents int, due_at text
        )
    """)
    db.execute("CREATE TABLE billing.payments (invoice_id text)")
    db.execute("""
        CREATE VIEW billing.unpaid_invoices AS
        SELECT DISTINCT ON (invoice_id) invoice_id, customer_id, amount_cents, due_at
        FROM billing.invoices i
        WHERE NOT EXISTS (SELECT 1 FROM billing.payments p WHERE p.invoice_id = i.invoice_id)
        ORDER BY invoice_id, revision DESC
    """)
    db.execute("CREATE INDEX unpaid_idx ON billing.unpaid_invoices (invoice_id)")
    db.execute("""
        CREATE TABLE billing.policy_versions (
            policy_id text, revision int, reminder_days int[], suspend_after_days int
        )
    """)
    db.execute("""
        CREATE VIEW billing.dunning_policy AS
        SELECT DISTINCT ON (policy_id) policy_id, reminder_days, suspend_after_days
        FROM billing.policy_versions ORDER BY policy_id, revision DESC
    """)
    db.execute("CREATE INDEX policy_idx ON billing.dunning_policy (policy_id)")
    db.execute("INSERT INTO billing.policy_versions VALUES ('default', 1, ARRAY[1,3,7], 14)")


async def main():
    async with sandbox(app, setup) as demo:

        def reminders():
            return demo.rows("""
                SELECT subkey FROM operation_history
                WHERE action = 'send_reminder' AND status = 'result' ORDER BY subkey
            """)

        def holds():
            return demo.rows("""
                SELECT subkey FROM confirmed WHERE action = 'suspend' AND target IS NOT NULL
            """)

        # Only the first deadline needs to pass in real time.
        due = datetime.now(UTC) - timedelta(days=1) + timedelta(seconds=2)
        demo.db.execute("INSERT INTO billing.invoices VALUES ('early', 1, 'Globex', 30000, %s)", (due.isoformat(),))
        async with asyncio.timeout(90):
            while not reminders():
                await asyncio.sleep(0.1)
        demo.db.execute("INSERT INTO billing.payments VALUES ('early')")
        await demo.expect({})
        assert reminders() == [("early/1",)] and not holds()
        print("Globex paid after one reminder. Its invoice left the schedule.")

        due = datetime.now(UTC) - timedelta(days=2, hours=12)
        demo.db.execute("INSERT INTO billing.invoices VALUES ('late', 1, 'Acme', 120000, %s)", (due.isoformat(),))
        await demo.expect({})
        assert reminders() == [("early/1",), ("late/1",)]
        demo.db.execute("INSERT INTO billing.policy_versions VALUES ('default', 2, ARRAY[1,2,7], 14)")
        await demo.expect({})
        assert reminders() == [("early/1",), ("late/1",), ("late/2",)] and not holds()
        print("Moving the second reminder to day 2 made it due immediately.")

        # A due date correction places the invoice past the remaining deadlines.
        due = datetime.now(UTC) - timedelta(days=15)
        demo.db.execute("INSERT INTO billing.invoices VALUES ('late', 2, 'Acme', 120000, %s)", (due.isoformat(),))
        suspended = {"dun:late": "suspended"}
        await demo.expect(suspended)
        sent = [("early/1",), ("late/1",), ("late/2",), ("late/3",)]
        assert reminders() == sent and holds() == [("late",)]

        demo.db.execute("INSERT INTO billing.policy_versions VALUES ('default', 3, ARRAY[1,2,7], 30)")
        await demo.expect(suspended, invalid=("dun:late",))
        assert not holds() and reminders() == sent
        print("Extending the grace period to day 30 lifted the hold while the invoice was still unpaid.")

        demo.db.execute("INSERT INTO billing.policy_versions VALUES ('default', 4, ARRAY[1,2,7], 14)")
        await demo.expect(suspended)
        assert holds() == [("late",)]
        demo.db.execute("INSERT INTO billing.payments VALUES ('late')")
        await demo.expect({})
        assert not holds() and reminders() == sent
        assert not demo.rows("SELECT * FROM billing.unpaid_invoices")
        print("Payment lifted the renewed hold. All four reminders stayed sent exactly once.")


if __name__ == "__main__":
    asyncio.run(main())
