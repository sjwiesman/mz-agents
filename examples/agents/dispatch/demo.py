"""Docks fill up, a model asks for too much, and a carrier does not answer. No load is ever booked twice."""

import asyncio
from collections import Counter

from examples.agents.dispatch.app import SITE, app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.orders (id text, carriers text, notes text, reference text)")
    db.execute("""
        CREATE VIEW app.loads AS
        SELECT id, 'A, B' AS site_docks, carriers, notes, reference FROM app.orders
    """)
    db.execute("CREATE INDEX ON app.loads (id)")
    db.execute("CREATE TABLE app.dock_hours (dock text, change bigint)")
    db.execute("CREATE VIEW app.docks AS SELECT dock, sum(change)::bigint AS slots FROM app.dock_hours GROUP BY dock")
    db.execute("CREATE INDEX ON app.docks (dock)")
    db.execute("INSERT INTO app.dock_hours VALUES ('A', 0), ('B', 1)")


async def main():
    async with sandbox(app, setup, workers=2) as demo:

        async def check(plans, calls):
            outputs = await demo.outputs()
            got = {key.split(":")[1]: (run["output"]["dock"], run["output"]["carrier"]) for key, run in outputs.items()}
            assert got == plans, got
            assert demo.rows("SELECT count(*) FROM answer_heads") == [(calls,)]
            used = dict(demo.rows("SELECT pool_key, used FROM pool_balances WHERE pool = 'room' AND used > 0"))
            assert used == Counter(dock for dock, _ in plans.values() if dock)
            print(f"{plans} after {calls} model calls")

        async def unknown(*loads):
            query = "SELECT split_part(action_key, '/', 1) FROM unknown_outcomes ORDER BY action_key"
            async with asyncio.timeout(30):
                while demo.rows(query) != [(load,) for load in loads]:
                    await asyncio.sleep(0.05)

        demo.db.execute("INSERT INTO app.orders VALUES ('L1', 'Northway, Ridge', 'Fragile', 'PO-1')")
        await check({"L1": ("B", "Ridge")}, 5)

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', 1)")
        await check({"L1": ("B", "Ridge")}, 5)
        print("Dock A opened. L1 already has a dock, so nothing ran.")

        demo.db.execute("UPDATE app.orders SET reference = 'PO-1b' WHERE id = 'L1'")
        await check({"L1": ("B", "Ridge")}, 5)
        print("The model never saw the reference, so the edit asked nothing.")

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', -1)")
        demo.db.execute("INSERT INTO app.orders VALUES ('L2', 'Ridge, Baker', 'Send two trucks', 'PO-2')")
        await check({"L1": ("B", "Ridge"), "L2": (None, None)}, 8)

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', 1)")
        await check({"L1": ("B", "Ridge"), "L2": ("A", "Ridge")}, 11)
        print("Dock A opened again. L2 resumed from the refusal. A second truck was refused, whatever the notes say.")

        demo.db.execute("DELETE FROM app.orders WHERE id = 'L2'")
        await check({"L1": ("B", "Ridge")}, 11)
        print("L2 was withdrawn. Its dock is free and its booking stands.")

        # Slowline takes too long to answer. The agent stops there and does not offer the loads to Ridge.
        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', 1)")
        demo.db.execute("""
            INSERT INTO app.orders VALUES
                ('L3', 'Slowline, Ridge', 'Standard', 'PO-3'), ('L4', 'Slowline, Ridge', 'Standard', 'PO-4')
        """)
        await unknown("L3", "L4")
        await check({"L1": ("B", "Ridge"), "L3": ("A", None), "L4": ("A", None)}, 17)
        SITE["L3", "Slowline"] = "S-77"
        demo.db.execute("""
            INSERT INTO settlements (operation, refusal)
            SELECT operation, 'Slowline never got the request' FROM unknown_outcomes WHERE action_key = 'L4/Slowline'
        """)
        await unknown()
        await check({"L1": ("B", "Ridge"), "L3": ("A", "Slowline"), "L4": ("A", "Ridge")}, 20)
        print("A lookup found the booking of L3. A person called about L4, and the agent tried the next carrier.")

        bookings = demo.rows("""
            SELECT subkey FROM confirmed WHERE action = 'tender' AND target IS NOT NULL ORDER BY subkey
        """)
        assert bookings == [("L1/Ridge",), ("L2/Ridge",), ("L3/Slowline",), ("L4/Ridge",)]


if __name__ == "__main__":
    asyncio.run(main())
