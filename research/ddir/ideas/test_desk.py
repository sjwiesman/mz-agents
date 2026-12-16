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
