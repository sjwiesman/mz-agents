"""Compare the same source edits and returning jobs under two conflict rules."""

import asyncio
from random import Random
from time import perf_counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server

from .probes import GENERAL, GUARD_INPUTS, GUARDS, summary


def trace(size, turns, general, seed=187):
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
            batch.extend(pulse("accesses", (0, k, 1), (e - 1, e, ""), e) if general else pulse("edits", (*k, 0), e, e))
        if e > 1:
            for t, i in enumerate(rng.sample(range(4 * size), size), 1):
                owner = ("job", str(i))
                pin = rng.randint(max(last_reply.get(owner, 1), e - 6), e - 1)
                last_reply[owner] = e
                reads = rng.sample(keys, 0 if i % 2 else 4)
                for k in reads:
                    batch.extend(
                        pulse("accesses", (t, k, 0), (pin, e, ""), e)
                        if general
                        else pulse("checks", (*k, 0), (t, pin), e)
                    )
                batch.extend(
                    pulse("accesses", (t, owner, 1), (pin, e, str(e)), e) if general else pulse("replies", t, owner, e)
                )
                if any(revisions.get(k, 0) > pin for k in reads):
                    retry.add(Update(t))
                else:
                    accepted.add(Update(t, owner))
        rng.shuffle(batch)
        yield e, batch, accepted, retry


async def measure(program, workers, size, turns=35):
    general = program == GENERAL
    if general:
        program += """
output "won" = resolve::accepted | filter((t, _) -> (t, 0) gt)
    | map((t, (owner, _)) -> (t, owner));
"""
    else:
        program += '\noutput "won" = owners;\noutput "retry" = stale_replies;\n'
    times = []
    async with server(program, ("accesses",) if general else GUARD_INPUTS, workers) as db:
        for e, rows, accepted, retry in trace(size, turns, general):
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
            old = await measure(GENERAL, workers, size)
            new = await measure(GUARDS, workers, size)
            print(workers, size, *old, *new, sep=",", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
