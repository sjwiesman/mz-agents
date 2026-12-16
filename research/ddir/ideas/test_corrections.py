from .lab import program, run, trace


@trace
async def test_scoped_correction(workers):
    a, b = (1, 2, 1), (2, 2, 1)
    src = program("specialists").replace(
        "let handling = input 3 : (Topic,int);", "let raw_handling = input 3 : (Topic,int);" + program("corrections")
    )
    async with run(src, 5, workers) as cut:
        await cut((1, 1, (a, a)), (1, 2, (b, b)), (2, a, 1), (2, b, 1), (3, a, 0), (3, b, 0), (4, a, ()), (4, b, ()))
        assert await cut.rows("review") == {(1, ()), (2, ())}
        await cut((5, a, (1, 5)))
        assert await cut.rows("eligible") == {(1, ())}
        await cut((5, a, (0, 4)))
        assert not await cut.rows("eligible")
        await cut()
        assert await cut.rows("eligible") == {(1, ())}
        await cut()
        assert not await cut.rows("eligible")
