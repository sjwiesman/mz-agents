from .lab import program, run, trace


@trace
async def test_excursion(workers):
    src = "let now = input 0 : ((), int);let members = input 1 : (int,int);let unknown = input 2 : (int,());"
    async with run(src + program("episodes"), 2, workers) as cut:
        await cut((1, 1, 90))
        await cut((1, 1, 90, -1), (1, 1, 93))
        assert await cut.rows("active") == {(1, (1, 90, 93))}
        await cut((2, 1, ()), (1, 1, 93, -1))
        assert not await cut.rows("completed")
        await cut((2, 1, (), -1))
        await cut((1, 1, 90))
        assert await cut.rows("active") == {(1, (5, 90, 90))}
        assert await cut.rows("completed") == {((1, 1), (4, 90, 93))}
