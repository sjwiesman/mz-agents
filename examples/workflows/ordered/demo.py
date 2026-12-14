"""Accept a burst before worker startup, retry one request and extend the prefix."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.ordered.app import app
from mz_workflows.runtime import journal


def setup(db):
    journal.install(db)
    for i, scan in enumerate(("depot", "van", "locker"), 1):
        journal.append(db, "P", f"s{i}", scan)


async def main():
    async with sandbox(app, setup) as demo:
        await demo.expect({"progress:P": 3})
        same = journal.append(demo.db, "P", "s2", "van")
        assert same == 2
        journal.append(demo.db, "P", "s4", "porch")
        await demo.expect({"progress:P": 4})
        assert demo.rows("SELECT count(*) FROM confirmed") == [(4,)]
        print("Four confirmed positions. The retry occupies its original slot.")


if __name__ == "__main__":
    asyncio.run(main())
