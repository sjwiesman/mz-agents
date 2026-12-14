"""Compare a reversed prefix, a completed trip and a refused compensation."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.saga.app import app


def setup(db):
    db.execute("CREATE TABLE app.booking_requests (trip text, rail text, room text, car text)")
    db.execute("CREATE VIEW app.orders AS SELECT DISTINCT trip, rail, room, car FROM app.booking_requests")
    db.execute("CREATE INDEX orders_idx ON app.orders (trip)")


async def main():
    async with sandbox(app, setup) as demo:
        demo.db.execute("INSERT INTO app.booking_requests VALUES ('T1', 'express', 'inn', 'sold-out')")
        outcomes = {"book:T1": {"status": "compensated", "failed_action": "reserve", "reason": "unavailable"}}
        await demo.expect(outcomes)
        demo.db.execute("""
            INSERT INTO app.booking_requests VALUES
                ('T2', 'express', 'inn', 'compact'),
                ('T3', 'express', 'locked', 'sold-out')
        """)
        outcomes["book:T2"] = {"status": "succeeded", "value": ["T2/rail", "T2/room", "T2/car"]}
        outcomes["book:T3"] = {
            "status": "blocked",
            "failed_action": "reserve",
            "compensation": "reserve",
            "reason": "manual cancellation required",
        }
        await demo.expect(outcomes)
        assert demo.rows("""SELECT f.subkey FROM operation_history i JOIN operation_history f
            ON i.subkey = f.operation WHERE i.action='reserve$compensate' ORDER BY i.owner, i.epoch""") == [
            ("T1/room",),
            ("T1/rail",),
            ("T3/room",),
        ]
        print("One completed trip. One compensated trip. One refused room cancellation stops before rail.")


if __name__ == "__main__":
    asyncio.run(main())
