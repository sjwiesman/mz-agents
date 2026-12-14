"""Process independent pages, replace one and withdraw another."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.batch.app import app


def setup(db):
    db.execute("CREATE TABLE app.revisions(page text, version int)")
    db.execute("CREATE TABLE app.withdrawals(page text)")
    db.execute("""
        CREATE VIEW app.pages AS
        SELECT page, max(version) AS version
        FROM app.revisions r
        WHERE NOT EXISTS (SELECT 1 FROM app.withdrawals w WHERE w.page = r.page)
        GROUP BY page
    """)
    db.execute("INSERT INTO app.revisions VALUES ('cover',1), ('map',1), ('index',1), ('credits',1)")


async def main():
    async with sandbox(app, setup, workers=2) as demo:
        # An unfinished or invalid page contributes neither to the current
        # count nor to the sum. Always report coverage alongside the total.
        demo.db.execute("""
            CREATE VIEW app.summary AS
            SELECT count(*) AS pages_checked, sum(value::text::int) AS missing
            FROM mw.workflow_outputs JOIN mw.decision_status USING (workflow, row_key)
            WHERE workflow = 'check' AND valid
        """)
        demo.db.execute("CREATE DEFAULT INDEX ON app.summary")
        await demo.expect({"check:cover": 1, "check:map": 0, "check:index": 0, "check:credits": 0})
        assert demo.rows("SELECT * FROM app.summary") == [(4, 1)]
        demo.db.execute("INSERT INTO app.revisions VALUES ('cover',2)")
        await demo.expect({"check:cover": 0, "check:map": 0, "check:index": 0, "check:credits": 0})
        assert demo.rows("SELECT * FROM app.summary") == [(4, 0)]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(5,)]
        print("Four pages, one edit, five checks. No missing captions remain.")

        # Withdrawal is permanent for this page ID. A late revision cannot
        # restore it. The other page owners retain their results.
        demo.db.execute("INSERT INTO app.withdrawals VALUES ('map')")
        demo.db.execute("INSERT INTO app.revisions VALUES ('map',2)")
        await demo.expect({"check:cover": 0, "check:index": 0, "check:credits": 0})
        assert demo.rows("SELECT * FROM app.summary") == [(3, 0)]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(5,)]
        print("Map withdrawn. Its late revision caused no sixth check.")


if __name__ == "__main__":
    asyncio.run(main())
