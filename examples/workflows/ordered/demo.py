"""Fill a missing scan and replay a duplicate without skipping or repeating an export."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.ordered.app import app


def setup(db):
    db.execute("CREATE TABLE app.scan_events (parcel text, ordinal bigint, location text)")
    # The scanner assigns immutable positions starting at one per parcel.
    db.execute("""
        CREATE VIEW app.scans AS
        SELECT DISTINCT parcel || '/' || ordinal::text AS scan_id, parcel, ordinal, location
        FROM app.scan_events
    """)
    db.execute("CREATE INDEX scan_idx ON app.scans (scan_id)")
    db.execute("CREATE VIEW app.parcels AS SELECT DISTINCT parcel FROM app.scans")
    db.execute("CREATE INDEX parcel_idx ON app.parcels (parcel)")


async def main():
    async with sandbox(app, setup) as demo:
        demo.db.execute("INSERT INTO app.scan_events VALUES ('P',1,'depot'), ('P',3,'locker')")
        await demo.expect({"progress:P": 1})
        assert demo.rows("SELECT subkey FROM operation_history") == [("P/1",)]
        print("The locker scan waits for the missing van scan.")

        demo.db.execute("INSERT INTO app.scan_events VALUES ('P',2,'van')")
        await demo.expect({"progress:P": 3})
        demo.db.execute("INSERT INTO app.scan_events VALUES ('P',2,'van'), ('P',4,'porch')")
        await demo.expect({"progress:P": 4})
        assert demo.rows("SELECT subkey FROM operation_history ORDER BY epoch") == [
            ("P/1",),
            ("P/2",),
            ("P/3",),
            ("P/4",),
        ]
        print("All four scans were archived in order. Replaying the van scan had no effect.")


if __name__ == "__main__":
    asyncio.run(main())
