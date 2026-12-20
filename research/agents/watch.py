"""Compile alert rules to a transition relation. Compare DDIR to the direct Python interpreter."""

import asyncio
from collections import Counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server

from .model import HERE
from .policies import fires, universe
from .witness import advance, preview

SYMBOLS = ".iXM"


def transitions():
    for i, r in enumerate(universe()):
        for s in range(-2, r.consecutive):
            for c in SYMBOLS:
                after, page = advance(r, s, c)
                yield "rules", Update((i, s, ord(c)), (after, int(page)), 1, 1)


async def probe():
    programs = universe()
    histories = sorted({w for r in programs for w in preview(r)} | {"XMMX.XX", "iMMX.XX", "XX.XX"})
    # Stagger watch lifetimes for each history. The shared service takes
    # one sample at a time. Withdraw all grants when that history ends.
    edits = list(transitions())
    ledger = Counter()
    expected_closed = Counter()
    t = 1
    for n, w in enumerate(histories):
        for i, r in enumerate(programs):
            watch = n * len(programs) + i
            for name in ("links", "grants"):
                edits.extend([(name, Update(watch, i, 1, t)), (name, Update(watch, i, -1, t + len(w)))])
            expected_closed[Update(watch)] += 1
            ledger.update(Update(watch, t + offset - 1) for offset in fires(r, w))
        for c in w:
            edits.extend(pulse("ticks", (), (t, ord(c)), t))
            t += 1

    # Restore an old grant, revoke a fresh watch exactly when its alert
    # is due, and present contradictory readings to a third watch.
    r = next(i for i, r in enumerate(programs) if r.consecutive == 2 and r.scope == "public")
    for k, idx in ((0, 0), (-1, r), (-2, r)):
        edits.extend((name, Update(k, idx, 1, t)) for name in ("links", "grants"))
    edits.append(("grants", Update(-1, r, -1, t + 1)))
    edits.append(("grants", Update(-1, r, 1, t + 2)))
    # The second watch survives the first two ticks, then quarantines.
    ledger[Update(-2, t + 1)] += 1
    expected_closed.update((Update(-1), Update(-2)))
    for j in range(t, t + 5):
        edits.extend(pulse("ticks", (), (j, ord("X")), j))
    edits.extend(pulse("ticks", (), (t + 2, ord(".")), t + 2))
    async with server((HERE / "watch.ddp").read_text(), ("links", "grants", "ticks", "rules")) as db:
        await db.advance(edits, through=t + 6)
        for name, want in (("ledger", ledger), ("closed", expected_closed)):
            got = Counter(await db.peek(name, t + 6))
            assert got == want, (name, (got - want).most_common(5), (want - got).most_common(5))
    return len(histories), len(programs) * len(histories), ledger.total()


if __name__ == "__main__":
    print(asyncio.run(probe()))
