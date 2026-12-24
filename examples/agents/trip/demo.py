"""One stranded group. A flight sells out while the plan is made, and then another one is cancelled.

It plays a script unless EXAMPLE_MODEL names a model. A real model then also plays the travellers.
"""

import asyncio
import json
import os

from examples.agents import provider
from examples.agents.trip.app import app
from examples.agents.trip.cases import TRIPS, Trip
from examples.agents.trip.script import reply
from examples.agents.trip.world import ASKED, score, traveller
from examples.sandbox import Demo, sandbox


def setup(db):
    db.execute("CREATE TABLE app.parties (id text, event text, budget_cents bigint, travellers jsonb)")
    db.execute("""
        CREATE TABLE app.flights
            (trip text, id text, route text, arrives text, cents bigint, seats bigint, remarks text)
    """)
    db.execute("""
        CREATE VIEW app.trips AS
        SELECT p.id, p.event, p.budget_cents, p.travellers, f.flights
        FROM app.parties p JOIN (
            SELECT trip, jsonb_agg(jsonb_build_object(
                'id', id, 'route', route, 'arrives', arrives, 'cents', cents, 'seats', seats, 'remarks', remarks
            ) ORDER BY id) AS flights
            FROM app.flights GROUP BY trip
        ) f ON f.trip = p.id
    """)
    db.execute("CREATE INDEX ON app.trips (id)")
    # The airline sells seats all the time. The list the model reads is a little behind.
    db.execute("CREATE TABLE app.sales (flight text, seats bigint)")
    db.execute("""
        CREATE VIEW app.inventory AS
        SELECT f.flight, (f.seats - coalesce(s.sold, 0))::bigint AS seats
        FROM (SELECT trip || '/' || id AS flight, seats FROM app.flights) f
        LEFT JOIN (SELECT flight, sum(seats) AS sold FROM app.sales GROUP BY flight) s USING (flight)
    """)
    db.execute("CREATE INDEX ON app.inventory (flight)")
    db.execute("CREATE TABLE app.answers (id text, question text, text text)")
    db.execute("CREATE INDEX ON app.answers (id)")


def strand(demo: Demo, trip: Trip):
    for f in trip.flights:
        row = (trip.id, f.id, f.route, f.arrives, f.cents, f.seats, f.remarks)
        demo.db.execute("INSERT INTO app.flights VALUES (%s, %s, %s, %s, %s, %s, %s)", row)
    notes = json.dumps([{"name": who.name, "note": who.note} for who in trip.travellers])
    row = (trip.id, trip.event, trip.budget_cents, notes)
    demo.db.execute("INSERT INTO app.parties VALUES (%s, %s, %s, %s::jsonb)", row)


async def phone(demo: Demo):
    """Pass each question to the traveller and the answer to the agent."""
    scripted = os.getenv("EXAMPLE_MODEL", "scripted") == "scripted"
    adapter = None if scripted else provider.adapter(reply)

    async def deliver(trip: Trip, name: str, question: str):
        who = next(who for who in trip.travellers if who.name == name)
        answer = await traveller(trip, who, question, adapter)
        print(f"  From {name}: {answer}")
        demo.db.execute("INSERT INTO app.answers VALUES (%s, %s, %s)", (f"{trip.id}/{name}", question, answer))

    async with asyncio.TaskGroup() as group:
        while True:
            trip_id, name, question = await ASKED.get()
            group.create_task(deliver(TRIPS[trip_id], name, question))


def held(demo: Demo, trip_id: str) -> dict[str, str]:
    """The seats the ledger holds. The report does not count."""
    rows = demo.rows("SELECT target::jsonb FROM confirmed WHERE action = 'hold' AND target IS NOT NULL")
    plans = [plan["seats"] for (plan,) in rows if plan["trip"] == trip_id]
    assert len(plans) <= 1
    return plans[0] if plans else {}


async def finished(demo: Demo, *trips: str) -> dict:
    """Wait until each run ended after the last answer it asked for."""
    waiting = """
        SELECT 1 FROM operation_history
        WHERE action = 'ask'
        AND (target::jsonb ->> 'trip') || '/' || (target::jsonb ->> 'name') NOT IN (SELECT id FROM app.answers)
    """
    while True:
        await demo.drain.wait()
        if not demo.rows(waiting):
            # An answer that arrived in between can still wake a run.
            await demo.drain.wait()
            runs = dict(demo.rows("SELECT row_key, last_value FROM decision_status WHERE valid"))
            if set(trips) <= set(runs) and not demo.rows(waiting):
                return runs
        await asyncio.sleep(0.5)


async def main():
    trip = TRIPS["T1"]
    async with sandbox(app, setup, workers=2) as demo:
        calls = asyncio.create_task(phone(demo))

        async def show(what: str):
            async with asyncio.timeout(300):
                runs = await finished(demo, trip.id)
            seats = held(demo, trip.id)
            print(f"{what} {seats}\n  {runs[trip.id]['note']}\n  {score(trip, seats)}")
            return seats

        demo.db.execute("INSERT INTO app.sales VALUES ('T1/F2', 3)")
        strand(demo, trip)
        first = await show("F2 was sold out, whatever the list said. The agent made another plan.")
        assert first and "F2" not in first.values()

        demo.db.execute("DELETE FROM app.flights WHERE id = 'F4'")
        demo.db.execute("UPDATE app.flights SET seats = 6 WHERE id = 'F3'")
        demo.db.execute("DELETE FROM app.sales")
        # Max has to move. The travellers who answered are not asked again.
        asked = demo.rows("SELECT count(*) FROM operation_history WHERE action = 'ask'")
        second = await show("F4 was cancelled and F3 got a larger aircraft.")
        assert "F4" not in second.values()
        if os.getenv("EXAMPLE_MODEL", "scripted") == "scripted":
            assert score(trip, first).good == 6 and score(trip, first).wrong == ()
            assert second["Max"] == "F3"
            assert demo.rows("SELECT count(*) FROM operation_history WHERE action = 'ask'") == asked == [(2,)]

        demo.db.execute("DELETE FROM app.parties")
        await demo.outputs()
        assert not held(demo, trip.id)
        print("The trip was called off and every seat went back.")
        calls.cancel()


if __name__ == "__main__":
    asyncio.run(main())
