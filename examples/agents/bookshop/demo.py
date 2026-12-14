"""A collector wants the original folding map, even in a worn copy."""

import asyncio

from examples.agents import provider
from examples.agents.bookshop.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.watches (watch text, title text, max_cents int, preference text)")
    db.execute("""
        CREATE TABLE app.stock (
            copy_id text, rev int, title text, cents int, available bool, notes text
        )
    """)
    # A price change below the limit leaves the assessment untouched. Always
    # choose the latest revision before filtering out sold or expensive copies.
    db.execute("""
        CREATE VIEW app.candidates AS
        SELECT w.watch || '/' || s.copy_id AS pair_id, w.watch, s.copy_id,
               w.preference, s.notes AS condition
        FROM app.watches w
        JOIN (
            SELECT DISTINCT ON (copy_id) * FROM app.stock ORDER BY copy_id, rev DESC
        ) s USING (title)
        WHERE s.available AND s.cents <= w.max_cents
    """)
    db.execute("CREATE INDEX candidate_idx ON app.candidates (pair_id)")
    db.execute("CREATE TABLE app.settings (watch text, rev int, enabled bool, notify_after text)")
    db.execute("""
        CREATE VIEW app.delivery AS
        SELECT DISTINCT ON (watch) watch, enabled, notify_after
        FROM app.settings ORDER BY watch, rev DESC
    """)
    db.execute("CREATE INDEX delivery_idx ON app.delivery (watch)")
    db.execute("""
        INSERT INTO app.watches VALUES
            ('W7', 'Walking the Coast', 4000, 'Must include the original foldout map. Worn covers are fine.')
    """)
    db.execute("INSERT INTO app.settings VALUES ('W7', 1, true, '2100-01-01T08:00:00Z')")


async def main():
    async with sandbox(app, setup) as demo:

        def stock(revision, cents, available=True):
            demo.db.execute(
                """
                INSERT INTO app.stock VALUES
                    ('blue', %s, 'Walking the Coast', %s, %s,
                     'Scuffed boards. Original folding map intact in the rear pocket.')
            """,
                (revision, cents, available),
            )

        def active():
            return dict(demo.rows("SELECT action, subkey FROM confirmed WHERE target IS NOT NULL"))

        def calls():
            return demo.rows("SELECT count(*) FROM answer_heads")[0][0]

        stock(1, 5500)
        await demo.expect({})
        assert calls() == 0
        print("The blue copy costs $55. The $40 ceiling excludes it before any model call.")

        demo.db.execute("""
            INSERT INTO app.stock VALUES
                ('red', 1, 'Walking the Coast', 1900, true, 'Fine cloth binding. Map pocket empty.')
        """)
        rejected = (await demo.outputs())["discover:W7/red"]
        assert not rejected["matches"] and not active()
        print("Pass on the $19 red copy.", rejected["reason"])

        stock(2, 3500)
        await demo.expect({"discover:W7/red": rejected})
        assert active() == {"shortlist": "W7/blue"} and calls() == 2
        print("The blue copy is now $35. The shop sees the match during quiet hours.")

        stock(3, 3500, False)
        await demo.expect({"discover:W7/red": rejected})
        assert not active()
        demo.db.execute("INSERT INTO app.settings VALUES ('W7', 2, true, '2000-01-01T08:00:00Z')")
        await demo.expect({"discover:W7/red": rejected})
        assert not active() and calls() == 2
        print("The copy sold before morning. No stale alert went out.")

        stock(4, 3500)
        matched = await demo.outputs()
        assert matched["discover:W7/blue"]["matches"]
        print("The sale fell through.", matched["discover:W7/blue"]["reason"])
        assert active() == {"shortlist": "W7/blue", "notify": "W7/blue"}

        stock(5, 4200)
        await demo.expect({"discover:W7/red": rejected})
        assert active() == {"notify": "W7/blue"}
        stock(6, 3300)
        await demo.expect(matched)
        assert active() == {"shortlist": "W7/blue", "notify": "W7/blue"}
        assert calls() == 2
        assert demo.rows("SELECT count(*) FROM operation_history WHERE action = 'notify'") == [(1,)]
        print("Two condition assessments. One alert despite the price crossing the limit again.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
