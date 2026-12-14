"""An outage explains one report and leaves another in the independent queue."""

import asyncio

from examples.agents import provider
from examples.agents.incidents.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.incoming (ticket text, account text, region text, body text)")
    db.execute("CREATE VIEW app.reports AS SELECT DISTINCT * FROM app.incoming")
    db.execute("CREATE INDEX report_idx ON app.reports (ticket)")
    db.execute("CREATE TABLE app.grants (account text, rev int, allowed bool)")
    db.execute("""
        CREATE VIEW app.permissions AS
        SELECT DISTINCT ON (account) account, allowed FROM app.grants ORDER BY account, rev DESC
    """)
    db.execute("CREATE INDEX permission_idx ON app.permissions (account)")
    db.execute("CREATE TABLE app.updates (region text, rev int, incident text, impact text, severity int)")
    db.execute("""
        CREATE VIEW app.advisories AS
        SELECT DISTINCT ON (region) region, incident, impact, severity
        FROM app.updates ORDER BY region, rev DESC
    """)
    db.execute("CREATE INDEX advisory_idx ON app.advisories (region)")
    db.execute("INSERT INTO app.grants VALUES ('studio', 1, true)")
    db.execute("INSERT INTO app.updates VALUES ('west', 1, 'INC-42', 'Investigating slow exports', 1)")
    db.execute("""
        INSERT INTO app.incoming VALUES
            ('T1', 'studio', 'west', 'Every PDF export hangs at 99%. The slides look fine in the browser.')
    """)


async def main():
    async with sandbox(app, setup) as demo:

        def links():
            return dict(
                demo.rows("""
                SELECT subkey, target::jsonb ->> 'incident' FROM confirmed WHERE target IS NOT NULL
            """)
            )

        initial = await demo.outputs()
        assert initial["correlate:T1"]["incident"] is None and not links()
        baseline = demo.rows("SELECT count(*) FROM answer_heads")

        demo.db.execute("INSERT INTO app.updates VALUES ('west', 2, 'INC-42', 'Checking PDF workers', 2)")
        await demo.expect(initial)
        assert demo.rows("SELECT count(*) FROM answer_heads") == baseline
        print("An internal investigation changed. No public impact and no new model calls.")

        demo.db.execute("""
            INSERT INTO app.updates VALUES ('west', 3, 'INC-42', 'PDF exports stall before completion', 4)
        """)
        linked = (await demo.outputs())["correlate:T1"]
        assert linked["incident"] == "INC-42" and links() == {"T1": "INC-42"}
        print(linked["reason"])

        demo.db.execute("""
            INSERT INTO app.incoming VALUES
                ('T2', 'studio', 'west', 'My password reset email never arrived. I cannot sign in.')
        """)
        separate = (await demo.outputs())["correlate:T2"]
        assert separate["incident"] is None and links() == {"T1": "INC-42"}
        print(separate["reason"])

        calls = demo.rows("SELECT count(*) FROM answer_heads")
        demo.db.execute("INSERT INTO app.grants VALUES ('studio', 2, false)")
        final = await demo.outputs()
        assert final["correlate:T1"] is None and final["correlate:T2"] is None
        assert not links() and demo.rows("SELECT count(*) FROM answer_heads") == calls
        print("Revoking access clears the link and both findings without a model call.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
