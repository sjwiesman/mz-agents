"""Compare current-state agents with pre-authorized local decisions over identical source histories."""

import asyncio
from collections import Counter
from dataclasses import dataclass
from itertools import product

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server
from research.ddir.probes import ROOT


@dataclass(frozen=True)
class Window:
    start: int
    end: int
    deadline: int

    def eligible(self, t):
        return self.start <= t < min(self.end, self.deadline)


def trials():
    # Five phases relative to a period-five heartbeat, ten lengths, and
    # three endings. One third of the offers arrive exactly at expiry.
    for start, width in product(range(6, 11), range(1, 11)):
        yield Window(start, start + width, 25)
        yield Window(start, 25, start + width)
        yield Window(start, start + width, start)


async def standing():
    expected = Counter()
    batch = [edit for t in range(1, 26) for edit in pulse("cut", (), t, t)]
    for i, w in enumerate(trials(), 1):
        batch.extend(
            [
                ("requests", Update(i, (i, 1, 800, 1, w.deadline), 1, 1)),
                ("quotes", Update(i, (800, 1), 1, w.start)),
                ("quotes", Update(i, (800, 1), -1, w.end)),
            ]
        )
        if w.eligible(w.start):
            expected[Update(i, (i, 1, 800, w.start))] += 1
    # One seal after all quotes disappear. Does the full history change
    # the result relative to a worker sampling the latest state?
    async with server((ROOT / "standing.ddp").read_text(), ("requests", "quotes", "cut", "blocked")) as db:
        await db.advance(batch, through=25)
        rows = await db.peek("booked", 25)
        assert Counter(rows) == expected
        assert not await db.peek("waiting", 25)
        return len(rows)


def simulate(period: int | None, lag: int):
    """An optimistic latest-state worker. Once eligible it takes exactly lag ticks.

    A filtered event trigger takes its first snapshot on the opening edge. A heartbeat
    checks periodically. Both validate again at send. There is only one opportunity
    per lane, so a miss after revalidation cannot be recovered by a later retry.
    """
    checks = missed = stale = captured = 0
    for w in trials():
        times = (w.start,) if period is None else range(period, w.deadline, period)
        for t in times:
            if t >= w.deadline:
                break
            checks += 1
            if not w.eligible(t):
                continue
            if w.eligible(t + lag):
                captured += 1
            else:
                stale += 1
            break
        else:
            if w.eligible(w.start):
                missed += 1
    return dict(checks=checks, missed=missed, stale=stale, captured=captured)


if __name__ == "__main__":
    for lag in (0, 2, 5):
        for interval in (5, 1, None):
            print(lag, interval or "edge", simulate(interval, lag))
    print("DDIR stamped", asyncio.run(standing()))
