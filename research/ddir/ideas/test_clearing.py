from .lab import program, run, trace


@trace
async def test_cycle(workers):
    async with run(program("clearing"), 3, workers) as cut:
        changes = []
        for b in [0, 1]:
            for i in range(3):
                changes.extend([(1, b, (i, (i + 1) % 3, 100)), (2, (b, i), 0)])
            changes.append((3, b, b))
        await cut(*changes)
        assert await cut.rows("decisions") == {(0, 0), (1, 1)}
        assert not await cut.rows("net_debit")
        await cut((1, 1, (0, 1, 10)), (1, 2, (0, 1, 10)), (2, (2, 0), 10), (2, (2, 1), 0), (3, 2, 0))
        assert await cut.rows("net_debit") == {((2, 0), 10), ((2, 1), -10)}
