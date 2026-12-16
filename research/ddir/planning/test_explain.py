"""Replay the demanded rows for one optional receipt and invoice pair."""

from itertools import product
from pathlib import Path

from mz_workflows.ddir.codec import term

from ..ideas.lab import run, trace

PROGRAM = Path(__file__).with_name("quotas.ddp").read_text()


@trace
async def test_explain_alternative(workers):
    # Two payments could trade invoices. A separate third receipt in
    # another pool has no bearing on that exchange.
    rows = [
        *((p, i, (0, 1)) for p in (1, 2) for i in range(2)),
        *((3, j, r) for j, r in product(range(2), repeat=2)),
        (4, 0, 0),
        (4, 1, 1),
        (1, 2, (1, 1)),
        (2, 2, (1, 1)),
        (3, 2, 2),
        (4, 2, 2),
    ]
    async with run(PROGRAM, 5, workers) as cut:
        # Install the same source twice. The transformed copy emits one
        # demand set per source. The ordinary copy can replay that subset.
        db = cut.db
        await db.request(f"load why explain begin\n{PROGRAM}\nwhy end-load")
        commands = ["open"]
        for port, key, value in [*rows, ("query", 0, (1, 7))]:
            commands.append(f"feed why {port} {term(key)} val={term(value)} time=1")
        commands.extend(f"seal why {i} 2" for i in (*range(6), "query"))
        await db.request("\n".join([*commands, "spin", "shut"]))
        replay = set()
        for port in range(1, 6):
            demand = await db.request(f"peek why::demand:{port} as-of 1 as corgi")
            replay.update((port, r.key, r.value) for r in demand)

        # Keep each demanded row at its original multiplicity (one).
        # These inputs reproduce the output. The selected pairs suffice
        # for the reverse arcs even without their eligibility rows.
        assert replay == {
            (1, 0, (0, 1)),
            (1, 1, (0, 1)),
            (2, 0, (0, 1)),
            (2, 1, (0, 1)),
            (3, 0, 1),
            (3, 1, 0),
            (4, 0, 0),
            (4, 1, 1),
        }
        await cut(*replay)
        assert (0, 1) in await cut.rows("optional")
        # A standing query can be withdrawn. No query means no demand.
        close = ["open", "feed why query 0 val=tuple(1,7) diff=-1 time=2"]
        close.extend(f"seal why {i} 3" for i in (*range(6), "query"))
        await db.request("\n".join([*close, "spin", "shut"]))
        for port in range(1, 6):
            assert not await db.request(f"peek why::demand:{port} as-of 2 as corgi")
