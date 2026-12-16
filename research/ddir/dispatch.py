"""Time the real runtime graph with only the matching operator changed."""

import asyncio
from time import perf_counter

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, program
from mz_workflows.ddir.server import pulse, server

from .probes import recursive, summary


async def measure(program, slots, backlog, workers, turns=35):
    # Keep demand high without worker/network variability. A completion
    # without a proof releases its slot and sends the owner to the back.
    owners = [("job", f"{i:06}") for i in range(backlog)]
    changes = [(3, Update("orders", ("job", "@job")))]
    changes.extend((7, Update(i)) for i in range(slots))
    changes.extend((1, Update(("orders", k), k)) for _, k in owners)
    times = []
    waiting = {}
    async with server(program, INPUTS, workers) as db:
        tail = await db.tail("assigned")
        for epoch in range(1, turns + 1):
            for owner in owners:
                waiting.setdefault(owner, epoch)
            expected = set()
            for slot, owner in enumerate(sorted(waiting, key=lambda o: (waiting[o], o))[:slots]):
                del waiting[owner]
                expected.add(Update((slot, epoch), (owner, ("job", owner[1])), 1, epoch))
            changes.extend(pulse(9, (), epoch, epoch))
            start = perf_counter()
            await db.advance(changes)
            assigned = [r for r in tail.drain(epoch) if r.diff > 0]
            times.append((perf_counter() - start) * 1000)
            assert len(assigned) == len(expected) and set(assigned) == expected
            changes = [entry for row in assigned for entry in pulse(8, row.key, (), epoch + 1)]
    return summary(times[5:])


async def main():
    print("workers,slots,owners,recursive_p50_ms,recursive_p95_ms,rank_p50_ms,rank_p95_ms", flush=True)
    for workers in (1, 4):
        for slots, backlog in [(1, 512), (8, 512), (32, 512), (32, 8), (32, 4096)]:
            old = await measure(recursive(slots), slots, backlog, workers)
            new = await measure(program(slots), slots, backlog, workers)
            print(workers, slots, backlog, *old, *new, sep=",", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
