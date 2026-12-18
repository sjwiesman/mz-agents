"""Compare a clock join and scheduled updates on the same source-time program."""

import asyncio
from time import perf_counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server

from .probes import ROOT, summary

DELAY = (ROOT / "stable.ddp").read_text().replace("(start, 2) add", "(start, 36) add")
CLOCK = DELAY.replace(
    "let mature = active | delay((_, (_, start)) -> ((start, 36) add));",
    """let mature = active | map((id, v) -> ((), (id, v)))
        | join(now) | filter((_, ((_, (_, start)), t)) -> ((start, 36) add, t) le)
        | map((_, (row, _)) -> row);""",
)
assert CLOCK != DELAY


async def measure(program, size, workers):
    async with server(program, ("offers", "stamp"), workers) as db:
        changes = [("offers", Update(i, 4)) for i in range(size)]
        times = []
        for t in range(1, 38):
            batch = [*changes, *pulse("stamp", (), t, t)]
            start = perf_counter()
            await db.advance(batch)
            times.append((perf_counter() - start) * 1000)
            changes = []
        # Force the same final fan-out in both programs. Exclude that
        # burst from the quiet ticks. Check the result after timing.
        assert not await db.peek("captured", 36)
        assert set(await db.peek("captured", 37)) == {Update(i, (4, 1, 37)) for i in range(size)}
        return *summary(times[5:-1]), round(times[-1], 2)


async def main():
    print("workers,offers,clock_p50_ms,clock_p95_ms,clock_fire_ms,delay_p50_ms,delay_p95_ms,delay_fire_ms", flush=True)
    for workers in (1, 4):
        for size in (100, 10000):
            old = await measure(CLOCK, size, workers)
            new = await measure(DELAY, size, workers)
            print(workers, size, *old, *new, sep=",", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
