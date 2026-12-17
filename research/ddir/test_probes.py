"""Independent oracles for first eligibility, stable runs and runtime substitutions."""

import asyncio
from collections import Counter
from random import Random

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.server import pulse, server

from .guards import measure
from .probes import GENERAL, GUARD_INPUTS, GUARDS, ROOT


@pytest.fixture(params=[1, 4])
def workers(request):
    return request.param


def test_guards(workers):
    for program in (GUARDS, GENERAL):
        asyncio.run(measure(program, workers, 16, turns=55))


def test_two_writers_need_general_occ():
    # Outside the pump's contract. Pin the counterexample to prevent
    # treating the specialization as a general transaction protocol.
    async def check():
        for program, inputs, expected in (
            (GENERAL, ("accesses",), [Update(2)]),
            (GUARDS + '\noutput "retry" = stale_replies;\n', GUARD_INPUTS, []),
        ):
            async with server(program, inputs) as db:
                rows = []
                for t in (1, 2):
                    if program == GENERAL:
                        rows.extend(pulse("accesses", (t, ("job", "x"), 1), (0, 1, str(t)), 1))
                    else:
                        rows.extend(pulse("replies", t, ("job", "x"), 1))
                await db.advance(rows)
                assert await db.peek("retry", 1) == expected

    asyncio.run(check())


def changes(channel, before, after):
    # Treat inputs as complete multisets, including identical duplicates.
    deltas = Counter(after)
    deltas.subtract(before)
    return [(channel, Update(k, v, d)) for (k, v), d in deltas.items() if d]


def unique(rows):
    counts = Counter(k for k, _ in rows)
    return {k: v for k, v in rows if counts[k] == 1}


def freight():
    # The cheaper offer lasts a single cut. Order 1 is too large.
    # Order 2 beats 3 on ID. Order 4 expires exactly when the price falls.
    orders = [(i, (1, n, 5, 0, end)) for i, n, end in [(1, 9, 9), (2, 3, 9), (3, 2, 9), (4, 1, 2)]]
    yield orders, [(1, (6, 4))], False
    yield orders, [(1, (4, 4))], False
    yield [], [], False
    # A reappearing booked ID cannot spend twice. Neither a duplicate
    # offer nor an unready one can grant the remaining order.
    yield orders, [(1, (5, 5))] * 2, False
    yield orders, [(1, (5, 5))], True
    yield orders, [(1, (5, 5))], False
    yield [], [], False
    rng = Random(109)
    requests = {}
    for t in range(8, 108):
        for i in range(t * 3, t * 3 + 3):
            requests[i] = (
                rng.randrange(4),
                rng.randint(1, 6),
                rng.randint(1, 8),
                rng.randrange(4),
                t + rng.randint(1, 9),
            )
        requests = {i: v for i, v in requests.items() if v[-1] >= t - 1 and rng.random() > 0.09}
        rows = list(requests.items())
        if rows and rng.random() < 0.5:
            rows.append(rng.choice(rows))
        prices = [(k, (rng.randint(1, 9), t + rng.randint(0, 10))) for k in range(4) if rng.random() > 0.15]
        if prices and rng.random() < 0.5:
            prices.append((prices[0][0], (2, 90)))
        yield rows, prices, rng.random() < 0.1


def test_standing(workers):
    async def check():
        booked = {}
        used = Counter()
        previous = ([], [], [])
        rng = Random(33)
        async with server((ROOT / "standing.ddp").read_text(), ("requests", "quotes", "cut", "blocked"), workers) as db:
            for t, (orders, quotes, blocked) in enumerate(freight(), 1):
                current = (orders, quotes, [((), ())] if blocked else [])
                batch = [*pulse("cut", (), t, t)]
                for channel, old, new in zip(("requests", "quotes", "blocked"), previous, current, strict=True):
                    batch.extend(changes(channel, old, new))
                previous = current
                rng.shuffle(batch)
                await db.advance(batch)
                prices = unique(quotes) if not blocked else {}
                waiting = {}
                for i, request in sorted(unique(orders).items(), key=lambda pair: (pair[1][3], pair[0])):
                    lane, n, ceiling, _, end = request
                    if i in booked or t >= end or n <= 0:
                        continue
                    price, limit = prices.get(lane, (0, 0))
                    if price <= ceiling and used[lane] + n <= limit:
                        used[lane] += n
                        booked[i] = (lane, n, price, t)
                    else:
                        waiting[i] = request
                for name, expected in (("booked", booked), ("waiting", waiting)):
                    rows = await db.peek(name, t)
                    assert set(rows) == {Update(i, v) for i, v in expected.items()}, t
                if t in (3, 5):
                    assert booked == {2: (1, 3, 4, 2)}
                if t == 7:
                    assert booked == {2: (1, 3, 4, 2), 3: (1, 2, 5, 6)}

    asyncio.run(check())


def test_stable(workers):
    async def check():
        # Same offer returns after a gap. Changes on the exact boundary
        # reset the duration. A later withdrawal preserves the capture.
        snapshots = [{1: 4, 2: 7}, {2: 7}, {1: 4, 2: 6}, {1: 4, 2: 6}, {1: 4, 2: 6}, {}, {1: 1}]
        rng = Random(131)
        snapshots.extend({k: rng.randrange(3) for k in range(60) if rng.random() < 0.8} for _ in range(40))
        last = {}
        start = {}
        captured = {}
        async with server((ROOT / "stable.ddp").read_text(), ("offers", "stamp"), workers) as db:
            for t, offers in enumerate(snapshots, 1):
                await db.advance([*changes("offers", last.items(), offers.items()), *pulse("stamp", (), t, t)])
                for i, v in offers.items():
                    if last.get(i) != v:
                        start[i] = t
                    if t - start[i] == 2:
                        captured.setdefault(i, (v, start[i], t))
                last = offers
                assert set(await db.peek("captured", t)) == {Update(i, v) for i, v in captured.items()}, t
                if t == 6:
                    assert captured == {1: (4, 3, 5), 2: (6, 3, 5)}

    asyncio.run(check())


def test_silent_frontier(workers):
    # Only two feed times separated by a long gap. Moving the frontier
    # alone must close a scheduled result at its own time in that gap.
    async def check():
        program = (ROOT / "stable.ddp").read_text().replace("(start, 2) add", "(start, 900000) add")
        async with asyncio.timeout(10), server(program, ("offers", "stamp"), workers) as db:
            tail = await db.tail("captured")
            await db.advance([("offers", Update(1, 4)), ("offers", Update(2, 7)), *pulse("stamp", (), 1, 1)])
            assert not tail.drain(1)
            await db.request("""open
feed mw offers 1 val=4 diff=-1 time=900001
seal mw offers 1000001
seal mw stamp 1000001
spin
shut""")
            assert tail.drain(1000000) == [Update(2, (7, 1, 900001), 1, 900001)]
            assert await db.peek("captured", 1000000) == [Update(2, (7, 1, 900001))]

    asyncio.run(check())


def test_first(workers):
    async def check():
        async with server((ROOT / "first.ddp").read_text(), ("offers", "stamp"), workers) as db:
            await db.advance(
                [
                    ("offers", Update("a", "4", 2)),
                    ("offers", Update("b", "1")),
                    ("offers", Update("b", "2")),
                    *pulse("stamp", (), 1, 1),
                ]
            )
            assert not await db.peek("captured", 1)
            await db.advance(
                [("offers", Update("a", "4", -1)), ("offers", Update("b", "2", -1)), *pulse("stamp", (), 2, 2)]
            )
            await db.advance(
                [
                    ("offers", Update("a", "4", -1)),
                    ("offers", Update("a", "3")),
                    ("offers", Update("b", "1", -1)),
                    *pulse("stamp", (), 3, 3),
                ]
            )
            assert set(await db.peek("captured", 3)) == {Update("a", ("4", 2)), Update("b", ("1", 2))}

    asyncio.run(check())
