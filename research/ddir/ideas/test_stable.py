from .lab import program, run, trace


@trace
async def test_absence_and_quiet_interval(workers):
    src = """let now = input 0 : ((), int);
    let expected = input 1 : (int,int);
    let seen = input 2 : (int,int);
    let watch = expected(i,v) * !seen(i,_) |- (i,v);"""
    async with run(src + program("stable").replace("DURATION", "2"), 2, workers) as cut:
        await cut((1, 1, 1), (1, 2, 1))
        await cut((1, 2, 1, -1), (1, 2, 2))
        await cut((2, 1, 5))
        assert not await cut.rows("qualified")
        await cut((2, 1, 5, -1))
        assert await cut.rows("qualified") == {(2, (2, 2))}
        await cut((1, 2, 2, -1))
        await cut()
        assert await cut.rows("qualified") == {(1, (1, 4))}
