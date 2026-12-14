"""The first durable request wins. Repeating an ID recovers its original outcome."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.claims.app import app
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)


async def main():
    async with sandbox(app, setup) as demo:
        green = await journal.claim(demo.db, "seat/42", "request-a", "green")
        blue = await journal.claim(demo.db, "seat/42", "request-b", "blue")
        retry = await journal.claim(demo.db, "seat/42", "request-a", "green")
        assert green and not blue and retry
        print("Green wins. Blue loses. A retry after a lost reply returns the original win.")
        await demo.expect({"decision:seat/42/1": "won", "decision:seat/42/2": "lost"})
        print("The worker independently projects both decisions.")


if __name__ == "__main__":
    asyncio.run(main())
