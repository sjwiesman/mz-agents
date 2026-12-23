"""Two loads want dock A. One settles for B, and the other gets A when it opens."""

import asyncio

from examples.agents.dispatch.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.orders (id text, notes text, reference text)")
    db.execute("""
        CREATE VIEW app.loads AS
        SELECT id, 'A, B' AS site_docks, 'Northway, Ridge' AS carriers, notes, reference FROM app.orders
    """)
    db.execute("CREATE INDEX ON app.loads (id)")
    db.execute("CREATE TABLE app.dock_hours (dock text, change bigint)")
    db.execute("CREATE VIEW app.docks AS SELECT dock, sum(change)::bigint AS slots FROM app.dock_hours GROUP BY dock")
    db.execute("CREATE INDEX ON app.docks (dock)")
    db.execute("INSERT INTO app.dock_hours VALUES ('A', 0), ('B', 1)")


async def main():
    async with sandbox(app, setup) as demo:

        async def check(plans, calls):
            outputs = await demo.outputs()
            got = {key.split(":")[1]: (run["output"]["dock"], run["output"]["carrier"]) for key, run in outputs.items()}
            assert got == plans, got
            assert demo.rows("SELECT count(*) FROM answer_heads") == [(calls,)]
            used = dict(demo.rows("SELECT pool_key, used FROM pool_balances WHERE pool = 'room' AND used > 0"))
            assert used == {dock: 1 for dock, _ in plans.values() if dock}
            print(f"{plans} after {calls} model calls")

        demo.db.execute("INSERT INTO app.orders VALUES ('L1', 'Fragile', 'PO-1')")
        await check({"L1": ("B", "Ridge")}, 5)

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', 1)")
        await check({"L1": ("B", "Ridge")}, 5)
        print("Dock A opened. L1 already has a dock, so nothing ran.")

        demo.db.execute("UPDATE app.orders SET reference = 'PO-1b' WHERE id = 'L1'")
        await check({"L1": ("B", "Ridge")}, 5)
        print("The model never saw the reference, so the edit asked nothing.")

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', -1)")
        demo.db.execute("INSERT INTO app.orders VALUES ('L2', 'Standard', 'PO-2')")
        await check({"L1": ("B", "Ridge"), "L2": (None, None)}, 8)

        demo.db.execute("INSERT INTO app.dock_hours VALUES ('A', 1)")
        await check({"L1": ("B", "Ridge"), "L2": ("A", "Ridge")}, 11)
        print("Dock A opened again. L2 resumed from the refusal.")

        demo.db.execute("DELETE FROM app.orders WHERE id = 'L2'")
        await check({"L1": ("B", "Ridge")}, 11)
        bookings = demo.rows("""
            SELECT subkey FROM confirmed WHERE action = 'tender' AND target IS NOT NULL ORDER BY subkey
        """)
        assert bookings == [("L1/Ridge",), ("L2/Ridge",)]
        print("L2 was withdrawn. Its dock is free and its booking stands.")


if __name__ == "__main__":
    asyncio.run(main())
