"""Replay duplicate and out-of-order scans without losing an audit record."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.parcels.app import app


def setup(db):
    db.execute("CREATE TABLE app.scans(event_id text, parcel text, ordinal int, location text)")
    # A repeated delivery has identical contents. Conflicting versions of
    # the same event remain duplicate keys and block that audit decision.
    db.execute("CREATE VIEW app.events AS SELECT DISTINCT * FROM app.scans")
    db.execute("""
        CREATE VIEW app.latest AS
        SELECT DISTINCT ON (parcel) *
        FROM app.events
        ORDER BY parcel, ordinal DESC, event_id DESC
    """)


async def main():
    async with sandbox(app, setup) as demo:
        # The intermediate location has no independent lifetime in the latest view.
        demo.db.execute("""
            INSERT INTO app.scans VALUES
                ('s1', 'P', 1, 'depot'),
                ('s3', 'P', 3, 'locker')
        """)
        expected = {"track:P": "locker", "audit:s1": "archived/s1", "audit:s3": "archived/s3"}
        await demo.expect(expected)
        print("Two scans arrived together. The display went straight to the locker.")

        demo.db.execute("""
            INSERT INTO app.scans VALUES
                ('s2', 'P', 2, 'van'),
                ('s3', 'P', 3, 'locker')
        """)
        await demo.expect({**expected, "audit:s2": "archived/s2"})
        assert demo.rows("SELECT subkey FROM operation_history WHERE kind='commit' ORDER BY subkey") == [
            ("s1",),
            ("s2",),
            ("s3",),
        ]
        assert demo.rows("SELECT result::jsonb FROM operation_history WHERE kind='maintain'") == [("locker",)]
        print("Late van scan archived. Duplicate locker scan ignored. Three exports, one display write.")


if __name__ == "__main__":
    asyncio.run(main())
