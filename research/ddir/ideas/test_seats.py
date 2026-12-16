from .lab import program, run, trace


@trace
async def test_last_reference(workers):
    async with run(program("seats"), 2, workers) as cut:
        await cut((2, 1, 2), (1, 1, (1, 10)), (1, 2, (1, 20)), (1, 3, (1, 20)), (1, 4, (1, 30)))
        assert len(await cut.rows("active")) == 3
        await cut((1, 2, (1, 20), -1))
        assert await cut.rows("active") == {(1, (1, 10)), (3, (1, 20))}
        await cut((1, 3, (1, 20), -1))
        assert await cut.rows("active") == {(1, (1, 10)), (4, (1, 30))}
        assert await cut.rows("used") == {(1, 2)}
