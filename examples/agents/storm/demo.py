"""Four parties compete for four flights while offers expire, notes change and seats return."""

import asyncio
import json

from examples.agents import provider
from examples.agents.storm.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.schedule (flight text, revision int, seats bigint)")
    db.execute("CREATE TABLE app.cancellations (flight text, cancelled bool)")
    db.execute("""
        CREATE VIEW app.flights AS
        SELECT DISTINCT ON (flight) flight, seats FROM app.schedule ORDER BY flight, revision DESC
    """)
    db.execute("CREATE INDEX flight_idx ON app.flights (flight)")
    db.execute("CREATE TABLE app.itineraries (option text, legs jsonb, overnight bool, arrival int)")
    # Lost supply never revokes a reservation. An itinerary with a cancelled leg stops being an
    # option instead, which moves offers off it. Reinstating the flight brings the option back.
    db.execute("""
        CREATE VIEW app.flying AS
        SELECT * FROM app.itineraries i
        WHERE NOT EXISTS (SELECT 1 FROM app.cancellations c WHERE c.cancelled AND i.legs ? c.flight)
    """)
    db.execute("CREATE TABLE app.bookings (party text, revision int, size int, note text, open bool)")
    db.execute("CREATE TABLE app.replies (party text, option text, accepted jsonb)")
    # A party that stops waiting leaves this view, which releases whatever it was offered.
    db.execute("""
        CREATE VIEW app.stranded AS
        SELECT b.party, b.size, b.note,
               CASE WHEN r.option IN (SELECT option FROM app.flying) THEN r.accepted END AS accepted
        FROM (SELECT DISTINCT ON (party) * FROM app.bookings ORDER BY party, revision DESC) b
        LEFT JOIN app.replies r USING (party)
        WHERE b.open
    """)
    db.execute("CREATE INDEX stranded_idx ON app.stranded (party)")
    db.execute("""
        CREATE VIEW app.options AS
        SELECT party || '/' || (row_number() OVER (PARTITION BY party ORDER BY arrival, option))::text AS position,
               option, legs, overnight
        FROM (SELECT DISTINCT party FROM app.bookings) b CROSS JOIN app.flying
    """)
    db.execute("CREATE INDEX option_idx ON app.options (position)")
    db.execute("INSERT INTO app.schedule VALUES ('D1',1,4), ('K1',1,4), ('K2',1,3), ('N1',1,0)")
    db.execute("""
        INSERT INTO app.itineraries VALUES
            ('direct', '["D1"]', false, 900), ('connect', '["K1","K2"]', false, 1100), ('morning', '["N1"]', true, 2000)
    """)


OFFERS = "SELECT row_key, value ->> 'status', value ->> 'option' FROM workflow_outputs ORDER BY row_key"
ROOM = "SELECT partition_key, available::int FROM capacity_usage ORDER BY partition_key"
CALLS = "SELECT count(*) FROM answer_heads"


async def main():
    async with sandbox(app, setup) as demo:

        def book(party, size, note, *, revision=1, open=True):
            demo.db.execute("INSERT INTO app.bookings VALUES (%s,%s,%s,%s,%s)", (party, revision, size, note, open))

        async def check(offers, room, calls):
            await demo.until(OFFERS, [(party, *offer) for party, offer in sorted(offers.items())])
            await demo.until(ROOM, list(zip(("D1", "K1", "K2", "N1"), room, strict=True)))
            await demo.until(CALLS, [(calls,)])

        family = "Two of us with a toddler and a baby. We must get home tonight."
        book("family", 4, family)
        await check({"family": ("offered", "direct")}, (0, 4, 3, 0), 1)
        book("mother", 2, "Travelling with my mother, who uses a wheelchair. We cannot manage a connection.")
        offers = {"family": ("offered", "direct"), "mother": ("waiting", None)}
        await check(offers, (0, 4, 3, 0), 2)
        book("sales", 1, "Meeting tomorrow. Any routing is fine tonight.")
        await check(offers | {"sales": ("offered", "connect")}, (0, 3, 2, 0), 3)
        print("The direct flight is full. Connections suit one of the two parties behind the family.")

        book("family", 4, "???", revision=2)
        await demo.until(CALLS, [(4,)])
        await check({"mother": ("waiting", None), "sales": ("offered", "connect")}, (0, 3, 2, 0), 4)
        print("The family's new note is unreadable. Their offer is under review but they keep their seats.")

        book("family", 4, family, revision=3, open=False)
        await check({"mother": ("offered", "direct"), "sales": ("offered", "direct")}, (1, 4, 3, 0), 4)
        print("The family's offer lapses. Both waiting parties move up without another model call.")

        demo.db.execute(
            "INSERT INTO app.replies VALUES ('mother', 'direct', %s::jsonb)",
            (json.dumps({"option": "direct", "legs": ["D1"]}),),
        )
        settled = {"mother": ("confirmed", "direct"), "sales": ("offered", "direct")}
        await check(settled, (1, 4, 3, 0), 4)
        print("Accepting the offer makes the same two seats permanent.")

        demo.db.execute("INSERT INTO app.cancellations VALUES ('D1', true)")
        await check({"mother": ("waiting", None), "sales": ("offered", "connect")}, (2, 3, 2, 0), 4)
        demo.db.execute("UPDATE app.cancellations SET cancelled = false")
        await check(settled, (1, 4, 3, 0), 4)
        print("The direct flight is cancelled, then reinstated. The confirmed seats are still theirs.")

        book("team", 4, "Four of us, all together please. One change is fine but no overnight.")
        await check(settled | {"team": ("waiting", None)}, (1, 4, 3, 0), 5)
        print("Four seats fit on the first connecting leg but not the second, so the team holds neither.")

        demo.db.execute("INSERT INTO app.schedule VALUES ('K2',2,6)")
        await check(settled | {"team": ("offered", "connect")}, (1, 0, 2, 0), 5)
        print("A larger aircraft takes over the second leg and the whole team is seated.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
