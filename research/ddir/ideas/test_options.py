from .lab import program, run, trace


@trace
async def test_greedy(workers):
    async with run(program("options"), 2, workers) as cut:
        await cut(
            (2, 1, ()),
            (2, 2, ()),
            (2, 3, ()),
            (1, (1, 1), 1),
            (1, (1, 2), 2),
            (1, (2, 1), 1),
            (1, (3, 1), 2),
            (1, (3, 2), 3),
        )
        assert await cut.rows("owners") == {(1, (1, 1)), (2, (3, 1))}
        await cut((1, (1, 1), 1, -1), (1, (4, 1), 3), (1, (4, 1), 4), (1, (5, 1), 3))
        assert await cut.rows("booked") == {(1, 1), (3, 1), (5, 1)}
        await cut((2, 4, ()))
        assert len(await cut.rows("owners")) == 3
