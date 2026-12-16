"""Run an installed waiting order through a brief price change on Materialize."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

from mz_workflows.ddir.bridge import cuts
from mz_workflows.runtime.prefix import connect
from tests.conftest import MZ_URL
from tests.reference.db import scratch

from .api import Phase, Receipt
from .demo import Trade, book, room
from .runtime import experiment


async def run(url: str):
    with scratch(url) as sql:
        sql.execute("CREATE TABLE marks (revision int, price int)")
        sql.execute("INSERT INTO marks VALUES (1, 9)")
        sql.execute("CREATE VIEW latest AS SELECT price FROM marks ORDER BY revision DESC LIMIT 1")
        sql.execute("CREATE DEFAULT INDEX ON latest")
        # The bridge's snapshot marker and one indexed feed share a frontier.
        sql.execute("""CREATE VIEW input_rows AS
            SELECT ''::text AS source, ''::text AS id, ''::text AS payload
            UNION ALL SELECT 'mark', 'ABC', price::text FROM latest""")
        sql.execute("CREATE DEFAULT INDEX ON input_rows")
        async with await connect(sql.info.dsn) as conn, experiment(room) as desk:
            stream = conn.cursor().stream("SUBSCRIBE input_rows WITH (PROGRESS)")
            assert isinstance(stream, AsyncGenerator)
            async with aclosing(stream), aclosing(cuts(stream)) as source:
                seen = []
                async for batch in source:
                    if not batch.rows:
                        continue
                    # Every tick replaces one unique mark. Apply the closing
                    # value after both signs have arrived, in source order.
                    (price,) = [int(str(row.value)) for _, row in batch.rows if row.diff == 1]
                    seen.append(price)
                    arrivals = []
                    if len(seen) == 1:
                        order = Trade(id=2, symbol="ABC", shares=20, priority=1, valid_until=batch.time + 60_000)
                        arrivals.append((book, order))
                    await desk.advance(
                        batch.time, *arrivals, quotes={"ABC/buy": (100, price), "ABC/sell": (100, price)}
                    )
                    if len(seen) == 1:
                        assert await desk.view("waiting") == {2: 1}
                        # Pause consumption until both changes are already in the source.
                        sql.execute("INSERT INTO marks VALUES (2, 4)")
                        sql.execute("INSERT INTO marks VALUES (3, 9)")
                        assert sql.execute("SELECT price FROM latest").fetchall() == [(9,)]
                    elif len(seen) == 2:
                        assert await desk.view("used") == {"ABC/buy": 80}
                        assert not desk.calls
                    else:
                        assert seen == [9, 4, 9]
                        await desk.drain()
                        _, phase, body = (await desk.view("decisions"))[2]
                        assert phase == Phase.BOOKED
                        assert Receipt.model_validate_json(body).price == 4
                        assert await desk.view("used") == {"ABC/buy": 180, "ABC/sell": -180}
                        print("Marks 9 → 4 → 9. Reserved 80 at 4, dispatched at the next cut, current exposure 180.")
                        return


async def main():
    async with asyncio.timeout(30):
        await run(MZ_URL)


if __name__ == "__main__":
    asyncio.run(main())
