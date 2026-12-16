from .lab import program, run, trace


@trace
async def test_recall(workers):
    src = """let now = input 0 : ((), int); let recalls = input 1 : (int,int);
    let shipments = input 2 : (int,(int,int)); let blocked = input 3 : (int,());"""
    async with run(src + program("snapshot"), 3, workers) as cut:
        await cut((1, 8, 1), (1, 9, 2), (3, 1, ()))
        assert await cut.rows("cohorts") == {(9, (2, 1))}
        await cut((2, 1, (5, 40)), (2, 2, (6, 35)), (3, 1, (), -1))
        await cut((2, 1, (5, 40), -1), (2, 1, (5, 41)), (1, 10, 1))
        assert await cut.rows("snapshot") == {((8, 5), 40), ((10, 5), 41)}
        assert await cut.rows("cohorts") == {(9, (2, 1)), (8, (1, 2)), (10, (1, 3))}
