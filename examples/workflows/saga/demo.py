"""Compare a reversed prefix, a completed trip and a refused compensation."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.saga.app import app
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)


async def main():
    async with sandbox(app, setup) as demo:
        await journal.append(demo.db, "orders", "trip", "express,inn,sold-out")
        outcomes = {"book:orders/1": {"status": "compensated", "failed_action": "reserve", "reason": "unavailable"}}
        await demo.expect(outcomes)
        await journal.append(demo.db, "orders", "ok", "express,inn,compact")
        await journal.append(demo.db, "orders", "manual", "express,locked,sold-out")
        outcomes["book:orders/2"] = {"status": "succeeded", "value": ["orders/2/rail", "orders/2/room", "orders/2/car"]}
        outcomes["book:orders/3"] = {
            "status": "blocked",
            "failed_action": "reserve",
            "compensation": "reserve",
            "reason": "manual cancellation required",
        }
        await demo.expect(outcomes)
        assert demo.rows("""SELECT f.subkey FROM operation_history i JOIN operation_history f
            ON i.subkey = f.operation WHERE i.action='reserve$compensate' ORDER BY i.owner, i.epoch""") == [
            ("orders/1/room",),
            ("orders/1/rail",),
            ("orders/3/room",),
        ]
        print("One completed trip. One compensated trip. One refused room cancellation stops before rail.")


if __name__ == "__main__":
    asyncio.run(main())
