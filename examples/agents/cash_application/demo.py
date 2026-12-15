"""A late credit note and an equal-total correction race treasury approval."""

import asyncio

from examples.agents import provider
from examples.agents.cash_application.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("""
        CREATE TABLE app.bank_feed (
            payment text, account text, currency text, cents bigint, memo text, prepared_by text
        )
    """)
    db.execute("CREATE TABLE app.posted (payment text)")
    db.execute("""
        CREATE VIEW app.unapplied AS
        SELECT DISTINCT * FROM app.bank_feed b
        WHERE NOT EXISTS (SELECT 1 FROM app.posted p WHERE p.payment = b.payment)
    """)
    db.execute("CREATE INDEX cash_idx ON app.unapplied (payment)")
    db.execute("""
        CREATE TABLE app.ledger (
            document text, account text, currency text, revision int, open_cents bigint
        )
    """)
    db.execute("""
        CREATE VIEW app.open_items AS
        SELECT DISTINCT ON (document) * FROM app.ledger ORDER BY document, revision DESC
    """)
    db.execute("CREATE INDEX item_idx ON app.open_items (document)")
    db.execute("CREATE TABLE app.signoffs (payment text, seq int, reviewer text, fingerprint text)")
    db.execute("""
        CREATE VIEW app.approvals AS
        SELECT DISTINCT ON (payment) payment, reviewer, fingerprint
        FROM app.signoffs ORDER BY payment, seq DESC
    """)
    db.execute("CREATE INDEX signoff_idx ON app.approvals (payment)")
    db.execute("""
        INSERT INTO app.ledger VALUES
            ('INV-481', 'AC7', 'USD', 1, 1000000),
            ('INV-482', 'AC7', 'USD', 1,  500000),
            ('INV-489', 'AC7', 'USD', 1,  120000)
    """)


async def main():
    async with sandbox(app, setup) as demo:

        async def exception(reason):
            item = (await demo.outputs())["reconcile:P91"]
            assert item["reason"] == reason
            assert demo.rows("SELECT target::jsonb FROM confirmed WHERE target IS NOT NULL") == [(item,)]
            assert not demo.rows("SELECT * FROM operation_history WHERE action='submit'")
            return item

        def approve(seq, reviewer, proposal):
            demo.db.execute(
                "INSERT INTO app.signoffs VALUES ('P91', %s, %s, %s)", (seq, reviewer, proposal["fingerprint"])
            )

        demo.db.execute("""
            INSERT INTO app.bank_feed VALUES ('P91', 'AC7', 'USD', 1450000,
                'RMT 884 / full settlement INV-481 and INV-482 less credit CR-19. INV-489 deferred to next run.',
                'ops-1')
        """)
        await exception("missing_document")
        demo.db.execute("INSERT INTO app.ledger VALUES ('CR-19', 'AC7', 'USD', 1, -40000)")
        assert (await exception("amount_break"))["residual_cents"] == -10000

        demo.db.execute("INSERT INTO app.ledger VALUES ('CR-19', 'AC7', 'USD', 2, -50000)")
        first = await exception("approval")
        assert [x["document"] for x in first["proposal"]["lines"]] == ["CR-19", "INV-481", "INV-482"]
        with demo.db.transaction():
            approve(1, "ops-2", first)
            demo.db.execute("""
                INSERT INTO app.ledger VALUES
                    ('INV-481', 'AC7', 'USD', 2, 990000), ('INV-482', 'AC7', 'USD', 2, 510000)
            """)
        corrected = await exception("approval")
        assert corrected["fingerprint"] != first["fingerprint"]
        print("The total is still $14,500. The first approval covers a different invoice split.")

        approve(2, "ops-1", corrected)
        await exception("approval")
        print("The preparer cannot approve the allocation.")
        approve(3, "ops-2", corrected)
        submitted = await demo.outputs()
        assert submitted["reconcile:P91"]["request_id"]
        approve(4, "ops-2", corrected)
        await demo.expect(submitted)
        demo.db.execute("INSERT INTO app.posted VALUES ('P91')")
        await demo.expect({})
        assert demo.rows("SELECT target::jsonb FROM confirmed WHERE target IS NOT NULL") == [(corrected["proposal"],)]
        assert demo.rows("SELECT count(*) FROM operation_history WHERE action='submit'") == [(1,)]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(1,)]
        print("One remittance assessment, one approved posting request. The exception queue is empty.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
