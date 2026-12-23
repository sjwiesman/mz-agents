"""Four GPUs. A job that needs all of them gets its turn, and two crashes pause new work."""

import asyncio

from examples.sandbox import sandbox
from examples.workflows.renders.app import app, finished, started

LINE = "SELECT row_key, name, needs, available FROM waiting_requests ORDER BY place, row_key"


def setup(db):
    db.execute("CREATE TABLE app.requests (id text, gpus int)")
    db.execute("CREATE VIEW app.jobs AS SELECT id AS key, id, gpus FROM app.requests")
    db.execute("CREATE INDEX ON app.jobs (key)")


async def main():
    started.clear()
    finished.clear()
    async with sandbox(app, setup, workers=4) as demo, asyncio.timeout(90):

        def submit(name, gpus):
            demo.db.execute("INSERT INTO app.requests VALUES (%s, %s)", (name, gpus))

        async def running(*names):
            while len(started) < len(names):
                await asyncio.sleep(0.05)
            assert started == list(names), started
            print("Started", ", ".join(names))

        async def line(*expected):
            while (rows := demo.rows(LINE)) != list(expected):
                await asyncio.sleep(0.05)
            print("In line", rows)

        submit("logo", 1)
        await running("logo")
        submit("intro", 1)
        await running("logo", "intro")
        submit("film", 4)
        await line(("film", "gpus/studio", 4, 2))
        # Two GPUs are free, but film keeps its place in line for them.
        submit("poster", 1)
        await line(("film", "gpus/studio", 4, 2), ("poster", "gpus/studio", 1, 2))

        finished["logo"].set_result(True)
        await line(("film", "gpus/studio", 4, 3), ("poster", "gpus/studio", 1, 3))
        finished["intro"].set_result(True)
        await running("logo", "intro", "film")
        finished["film"].set_result(True)
        await running("logo", "intro", "film", "poster")

        submit("trailer", 1)
        await running("logo", "intro", "film", "poster", "trailer")
        finished["poster"].set_result(False)
        finished["trailer"].set_result(False)
        while demo.rows("SELECT n FROM counter_values") != [(2,)]:
            await asyncio.sleep(0.05)
        submit("credits", 1)
        await line(("credits", "failures/studio", None, None))
        print("Two crashes pause the farm")
        await running("logo", "intro", "film", "poster", "trailer", "credits")
        finished["credits"].set_result(True)
        await demo.expect(
            {
                "produce:logo": "rendered",
                "produce:intro": "rendered",
                "produce:film": "rendered",
                "produce:poster": "crashed",
                "produce:trailer": "crashed",
                "produce:credits": "rendered",
            }
        )


if __name__ == "__main__":
    asyncio.run(main())
