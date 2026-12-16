"""Capture a fleeting row from a real indexed Materialize view without a worker."""

import asyncio
import os
from collections.abc import AsyncGenerator
from contextlib import aclosing

from mz_workflows.ddir.bridge import cuts
from mz_workflows.ddir.codec import Update, term
from mz_workflows.ddir.server import server
from mz_workflows.runtime.prefix import connect
from tests.conftest import DEFAULT_URL
from tests.reference.db import scratch

from .probes import ROOT


async def run(url):
    with scratch(url) as sql:
        # The empty source name is the subscription's snapshot marker.
        # The upstream view exposes only its latest price.
        sql.execute("CREATE TABLE prices (revision int, price int)")
        sql.execute("INSERT INTO prices VALUES (1, 9)")
        sql.execute("""CREATE VIEW latest AS SELECT price FROM prices ORDER BY revision DESC LIMIT 1""")
        sql.execute("CREATE DEFAULT INDEX ON latest")
        sql.execute("""CREATE VIEW input_rows AS
            SELECT ''::text AS source, ''::text AS id, ''::text AS payload
            UNION ALL
            SELECT 'eligible', 'A', price::text FROM latest WHERE price <= 5""")
        sql.execute("CREATE DEFAULT INDEX ON input_rows")
        async with await connect(sql.info.dsn) as source, server((ROOT / "first.ddp").read_text(), 2) as db:
            stream = source.cursor().stream("SUBSCRIBE input_rows WITH (PROGRESS)")
            assert isinstance(stream, AsyncGenerator)
            async with aclosing(stream), aclosing(cuts(stream)) as batches:
                # Wait until the initial snapshot is closed. Pause the
                # consumer until the cheap offer has already disappeared.
                assert not (await anext(batches)).rows
                sql.execute("INSERT INTO prices VALUES (2, 4)")
                sql.execute("INSERT INTO prices VALUES (3, 9)")
                assert sql.execute("SELECT price FROM latest").fetchall() == [(9,)]
                seen = []
                async for batch in batches:
                    if not batch.rows:
                        continue
                    t = batch.time
                    commands = ["open"]
                    for channel, row in batch.rows:
                        assert channel == 1 and row.key == ("eligible", "A") and row.value == "4"
                        seen.append((t, row.diff))
                        commands.append(f"feed mw 0 {term('A')} val={term(row.value)} diff={row.diff} time={t}")
                    # Use actual Materialize time for both event and frontier.
                    # Leave t+1 open, even if the next source cut is adjacent.
                    commands.extend(
                        [
                            f"feed mw 1 tuple() val={t} time={t}",
                            f"feed mw 1 tuple() val={t} diff=-1 time={t + 1}",
                            f"seal mw 0 {t + 1}",
                            f"seal mw 1 {t + 1}",
                            "spin",
                            "shut",
                        ]
                    )
                    await db.request("\n".join(commands))
                    if len(seen) >= 2:
                        assert seen == [(seen[0][0], 1), (t, -1)] and seen[0][0] < t
                        receipt = await db.peek("captured", t)
                        assert receipt == [Update("A", ("4", seen[0][0]))]
                        print(f"Eligible at {seen[0][0]}, gone at {t}. Current price 9. Captured {receipt[0].value}.")
                        return


async def main():
    async with asyncio.timeout(25):
        await run(os.getenv("MZ_URL", DEFAULT_URL))


if __name__ == "__main__":
    asyncio.run(main())
