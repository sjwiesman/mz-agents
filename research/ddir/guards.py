"""Compare the same source edits and returning jobs under two conflict rules."""

import asyncio
from random import Random
from time import perf_counter

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.server import RESOLVER, pulse, server

from .probes import GUARDS, summary


def trace(size, turns, seed=187):
    # Disjoint jobs with arbitrary overlapping source reads. A job may
    # only start at or after that owner's last reply. Its read set is
    # discovered at return. Include deletions and ABA as blind revisions.
    rng = Random(seed)
    last_reply = {}
    revisions = {}
    keys = [("$input", str(i)) for i in range(64)]
    for e in range(1, turns + 1):
        batch = []
        accepted = set()
        retry = set()
        for k in rng.sample(keys, 4):
            revisions[k] = e
            batch.extend(pulse(0, (0, k, 1), (e - 1, e, ""), e))
            accepted.add(Update(0, (k, (e, ""))))
        if e > 1:
            for t, i in enumerate(rng.sample(range(4 * size), size), 1):
                owner = ("job", str(i))
                pin = rng.randint(max(last_reply.get(owner, 1), e - 6), e - 1)
                last_reply[owner] = e
                reads = rng.sample(keys, 0 if i % 2 else 4)
                for k in reads:
                    batch.extend(pulse(0, (t, k, 0), (pin, e, ""), e))
                batch.extend(pulse(0, (t, owner, 1), (pin, e, str(e)), e))
                if any(revisions.get(k, 0) > pin for k in reads):
                    retry.add(Update(t))
                else:
                    accepted.add(Update(t, (owner, (e, str(e)))))
        rng.shuffle(batch)
        yield e, batch, accepted, retry


async def measure(program, workers, size, turns=35):
    scope = "resolve::" if program == RESOLVER else ""
    times = []
    async with server(program + f'\noutput "won" = {scope}accepted;\n', 1, workers) as db:
        for e, rows, accepted, retry in trace(size, turns):
            start = perf_counter()
            await db.advance(rows)
            times.append((perf_counter() - start) * 1000)
            for name, expected in (("won", accepted), ("retry", retry)):
                result = await db.peek(name, e)
                assert len(result) == len(expected) and set(result) == expected
    return summary(times[5:])


async def main():
    print("workers,jobs,occ_p50_ms,occ_p95_ms,guards_p50_ms,guards_p95_ms", flush=True)
    for workers in (1, 4):
        for size in (8, 64, 256):
            old = await measure(RESOLVER, workers, size)
            new = await measure(GUARDS, workers, size)
            print(workers, size, *old, *new, sep=",", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
