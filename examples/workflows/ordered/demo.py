"""Accept a burst on the live feed, retry one request and extend the prefix."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.ordered.app import app
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)


async def main():
    async with sandbox(app, setup) as demo:
        for i, scan in enumerate(("depot", "van", "locker"), 1):
            await journal.append(demo.db, "P", f"s{i}", scan)
        await demo.expect({"progress:P": 3})
        same = await journal.append(demo.db, "P", "s2", "van")
        assert same == 2
        await journal.append(demo.db, "P", "s4", "porch")
        await demo.expect({"progress:P": 4})
        assert demo.rows("SELECT count(*) FROM confirmed") == [(4,)]
        print("Four confirmed positions. The retry occupies its original slot.")


if __name__ == "__main__":
    asyncio.run(main())
