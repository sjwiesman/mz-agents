"""Inspect only the contiguous prefix and repair a correction inside it."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.inspection.app import app


def setup(db):
    db.execute("CREATE TABLE app.batches(batch text)")
    db.execute("CREATE TABLE app.samples(sample text, revision int, failed bool)")
    db.execute("""
        CREATE VIEW app.readings AS
        SELECT DISTINCT ON (sample) sample, failed
        FROM app.samples ORDER BY sample, revision DESC
    """)


async def main():
    async with sandbox(app, setup) as demo:

        def proofs():
            # An unchanged evaluation ID means the accepted graph still uses that exact leaf.
            return dict(
                demo.rows("""
                SELECT k, eid FROM members JOIN reads_by_node USING (eid)
                WHERE source = 'app.readings'
            """)
            )

        def flags():
            return demo.rows("SELECT subkey FROM confirmed WHERE target IS NOT NULL ORDER BY subkey")

        demo.db.execute("""
            INSERT INTO app.samples VALUES
                ('B/0',1,false), ('B/1',1,true), ('B/3',1,true), ('B/4',1,false),
                ('B/5',1,false), ('B/6',1,true), ('B/7',1,true)
        """)
        demo.db.execute("INSERT INTO app.batches VALUES ('B')")
        await demo.expect({"progress:B": 2})
        prefix = proofs()
        assert set(prefix) == {"B/0", "B/1", "B/2"} and not flags()
        print("Sample 2 is missing. Inspection stops before the gap.")

        demo.db.execute("INSERT INTO app.samples VALUES ('B/2',1,true)")
        await demo.expect({"progress:B": 8})
        before = proofs()
        assert all(prefix[key] == before[key] for key in ("B/0", "B/1"))
        assert flags() == [("B/2",), ("B/3",), ("B/7",)]
        print("The gap closes. Samples 2, 3 and 7 are flagged.")

        demo.db.execute("INSERT INTO app.samples VALUES ('B/2',2,false)")
        await demo.expect({"progress:B": 8})
        after = proofs()
        assert {k for k in before if before[k] != after[k]} == {"B/2", "B/3"}
        assert flags() == [("B/7",)]
        assert demo.rows("SELECT count(*) FROM operation_history WHERE subkey='B/7'") == [(1,)]
        print("Correcting sample 2 replaces just two leaves. The flag at 7 stays in place.")


if __name__ == "__main__":
    asyncio.run(main())
