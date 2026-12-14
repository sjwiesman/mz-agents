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
        outcomes = {"book:orders/1": {"status": "compensated", "completed": 2, "undone": 2}}
        await demo.expect(outcomes)
        await journal.append(demo.db, "orders", "ok", "express,inn,compact")
        await journal.append(demo.db, "orders", "manual", "express,locked,sold-out")
        outcomes["book:orders/2"] = {"status": "succeeded", "completed": 3, "undone": 0}
        outcomes["book:orders/3"] = {"status": "blocked", "completed": 2, "undone": 0}
        await demo.expect(outcomes)
        assert demo.rows("SELECT subkey FROM operation_history WHERE action='release' ORDER BY subkey") == [
            ("orders/1/rail",),
            ("orders/1/room",),
            ("orders/3/room",),
        ]
        print("One completed trip. One compensated trip. One refused room cancellation stops before rail.")


if __name__ == "__main__":
    asyncio.run(main())
