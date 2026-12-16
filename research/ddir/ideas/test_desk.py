from .lab import program, run, trace


@trace
async def test_credit_enables_earlier_buy(workers):
    async with run(program("desk"), 2, workers) as cut:
        await cut((1, 0, (1, 0, 90, 20)), (2, 1, (100, 1)))
        await cut((1, 1, (1, 1, 30, 20)), (1, 2, (1, 2, -20, 20)), (1, 3, (1, 3, 10, 4)))
        assert await cut.rows("waiting") == {(3, (1, 3, 10, 4))}
        assert await cut.rows("book") == {(0, (1, 90, 1, 1)), (1, (1, 30, 1, 2)), (2, (1, -20, 1, 2))}
        await cut()
        await cut((2, 1, (100, 1), -1), (2, 1, (120, 1)))
        assert await cut.rows("expired") == {(3, 4)}
        assert len(await cut.rows("book")) == 3


@trace
async def test_both_sides_against_repeated_serial_choice(workers):
    from random import Random

    rng = Random(73)
    booked = {}
    expired = {}
    active = {}
    old = None
    async with run(program("desk"), 2, workers) as cut:
        for t in range(1, 36):
            changes = []
            market = (50, rng.randint(1, 3))
            if old:
                changes.append((2, 1, old, -1))
            changes.append((2, 1, market, 1))
            old = market
            for key in range(t * 4, t * 4 + 4):
                active[key] = (1, rng.randrange(5), rng.choice([-35, -15, -5, 5, 15, 35]), t + rng.randrange(1, 6))
                changes.append((1, key, active[key], 1))
            rng.shuffle(changes)
            await cut(*changes)
            for key, (_, _, _, end) in list(active.items()):
                if end <= t:
                    expired[key] = end
                    del active[key]
            while True:
                balance = sum(v[1] for v in booked.values())
                for key, (_, _, n, _) in sorted(active.items(), key=lambda entry: (entry[1][1], entry[0])):
                    if (balance + n) * market[1] * (1 if n > 0 else -1) <= 50:
                        booked[key] = (1, n, market[1], t)
                        del active[key]
                        break
                else:
                    break
            assert await cut.rows("waiting") == set(active.items())
            assert await cut.rows("book") == set(booked.items())
            assert await cut.rows("expired") == set(expired.items())
