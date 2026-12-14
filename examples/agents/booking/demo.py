"""Observe partial success, withdraw authority, then approve a different itinerary."""

import asyncio

from examples.agents import provider
from examples.agents.booking.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.requests(trip text, revision int, hotel text, train text, authorized bool)")
    db.execute("""
        CREATE VIEW app.trips AS
        SELECT DISTINCT ON (trip) trip, hotel, train, authorized
        FROM app.requests ORDER BY trip, revision DESC
    """)
    db.execute("INSERT INTO app.requests VALUES ('weekend',1,'sold-out','express',true)")


async def main():
    async with sandbox(app, setup) as demo:

        def holds():
            return dict(demo.rows("SELECT subkey, result::jsonb FROM confirmed WHERE target IS NOT NULL"))

        await demo.expect({"advise:weekend": "review"})
        assert holds() == {"weekend/rail": "held/express"}
        assert demo.rows("SELECT subkey FROM operation_history WHERE refusal IS NOT NULL") == [("weekend/room",)]
        print("Room refused. The rail hold remains for review.")

        demo.db.execute("INSERT INTO app.requests VALUES ('weekend',2,'sold-out','express',false)")
        await demo.expect({"advise:weekend": "withdrawn"})
        assert not holds()
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(2,)]
        print("The traveler withdraws permission. The rail hold clears without a model call.")

        demo.db.execute("INSERT INTO app.requests VALUES ('weekend',3,'inn','express',true)")
        await demo.expect({"advise:weekend": "ready"})
        assert holds() == {"weekend/rail": "held/express", "weekend/room": "held/inn"}
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(4,)]
        print("With a different hotel both holds succeed. No tickets have been purchased.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
