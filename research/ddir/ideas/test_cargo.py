from .lab import program, run, trace


@trace
async def test_siblings_and_restriction(workers):
    async with run(program("cargo"), 2, workers) as cut:
        await cut((2, 1, 2), (1, 1, (1, 1)), (1, 1, (1, 2)), (1, 2, (1, 2)), (1, 3, (1, 1)), (1, 4, (1, 3)))
        assert await cut.rows("accepted") == {(2, ()), (4, ())}
        await cut((2, 2, 3))
        assert await cut.rows("violations") == {(2, 4), (4, 2)}
        await cut((1, 2, (1, 2), -1))
        assert await cut.rows("accepted") == {(3, ()), (4, ())}
        assert not await cut.rows("violations")
