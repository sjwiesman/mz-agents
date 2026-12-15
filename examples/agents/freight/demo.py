"""A single recovery slot on the Chicago to Memphis lane. Times are minutes into the shift."""

import asyncio

from examples.agents import provider
from examples.agents.freight.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("""
        CREATE TABLE app.manifest (
            load_id text, lane text, weight_kg int, deliver_by int, penalty_cents int, instructions text
        )
    """)
    db.execute("CREATE TABLE app.tracking (load_id text, revision int, terminal_eta int)")
    db.execute("""
        CREATE TABLE app.capacity (
            lane text, revision int, rail_cutoff int, truck_cutoff int, transit_minutes int,
            max_kg int, premium_cents int, service text, available bool
        )
    """)
    db.execute("CREATE VIEW app.lanes AS SELECT DISTINCT lane FROM app.capacity")
    db.execute("CREATE INDEX lane_idx ON app.lanes (lane)")
    db.execute("""
        CREATE VIEW app.ranked_loads AS
        WITH locations AS (
            SELECT DISTINCT ON (load_id) * FROM app.tracking ORDER BY load_id, revision DESC
        ), slots AS (
            SELECT DISTINCT ON (lane) * FROM app.capacity ORDER BY lane, revision DESC
        ), eligible AS (
            SELECT m.lane, m.load_id, m.instructions, s.service,
                   m.penalty_cents - s.premium_cents AS net_savings_cents
            FROM app.manifest m
            JOIN locations t USING (load_id)
            JOIN slots s USING (lane)
            WHERE s.available
              AND t.terminal_eta > s.rail_cutoff
              AND t.terminal_eta <= s.truck_cutoff
              AND s.truck_cutoff + s.transit_minutes <= m.deliver_by
              AND m.weight_kg <= s.max_kg
              AND m.penalty_cents > s.premium_cents
        )
        SELECT lane || '/' || (row_number() OVER (
                   PARTITION BY lane ORDER BY net_savings_cents DESC, load_id
               ))::text AS position_key, *
        FROM eligible
    """)
    db.execute("CREATE INDEX rank_idx ON app.ranked_loads (position_key)")
    db.execute("""
        INSERT INTO app.capacity VALUES
            ('CHI-MEM', 1, 120, 180, 540, 18000, 80000,
             'Mandatory cross-dock at origin. All pallets unloaded and reloaded by forklift.', true)
    """)
    db.execute("""
        INSERT INTO app.manifest VALUES
            ('HX', 'CHI-MEM', 22000, 780, 990000, 'Standard freight'),
            ('A1', 'CHI-MEM', 12000, 780, 500000, 'Original seal must remain intact. Transloading prohibited.'),
            ('B2', 'CHI-MEM', 14000, 780, 310000, 'Pallet transfer by forklift permitted.'),
            ('C3', 'CHI-MEM', 11000, 750, 410000, 'Cross-docking allowed. Forklift pockets on all crates.')
    """)


async def main():
    async with sandbox(app, setup) as demo:

        async def check(load, savings, calls):
            decision = (await demo.outputs())["recover:CHI-MEM"]
            assert decision["load_id"] == load and decision["net_savings_cents"] == savings
            assert decision["first_exception"]["load_id"] == "A1"
            held = demo.rows("SELECT target::jsonb ->> 'load_id' FROM confirmed WHERE target IS NOT NULL")
            assert held == ([(load,)] if load else [])
            assert demo.rows("SELECT count(*) FROM answer_heads") == [(calls,)]
            print(f"Assignment {load}, net avoided cost ${savings / 100:,.2f}, {calls} model assessments so far.")

            return decision["first_exception"]["reason"]

        demo.db.execute("INSERT INTO app.tracking VALUES ('HX',1,130), ('A1',1,128), ('B2',1,145), ('C3',1,110)")
        blocked = await check("B2", 230000, 2)
        print("HX exceeds capacity. C3 can still make rail. A1 requires intervention.", blocked)

        demo.db.execute("INSERT INTO app.tracking VALUES ('C3',2,150)")
        await check("C3", 330000, 3)
        proof = await demo.drain.witnesses("app.lanes")
        assert proof
        demo.db.execute("INSERT INTO app.tracking VALUES ('B2',2,195)")
        await check("C3", 330000, 3)
        assert await demo.drain.witnesses("app.lanes") == proof
        print("Lower-ranked B2 missed the truck cutoff. The decision stayed valid.")

        demo.db.execute("INSERT INTO app.tracking VALUES ('B2',3,165), ('C3',3,190)")
        await check("B2", 230000, 3)
        demo.db.execute("INSERT INTO app.tracking VALUES ('B2',4,205)")
        await check(None, 0, 3)
        assert demo.rows("SELECT target::jsonb ->> 'load_id' FROM operation_history ORDER BY epoch") == [
            ("B2",),
            ("C3",),
            ("B2",),
            (None,),
        ]


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
