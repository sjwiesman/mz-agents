from .lab import program, run, trace


@trace
async def test_pooled_question(workers):
    async with run(program("inference") + program("attention"), 4, workers) as cut:
        changes = [(1, 1, (1, 1000, 10)), (1, 2, (1, 950, 11)), (2, 11, 1)]
        for lane in range(2, 5):
            changes.extend([(1, 2 * lane, (lane, 500, 20)), (1, 2 * lane + 1, (lane, 400, 11))])
        await cut(*changes)
        assert await cut.rows("offer") == {((), (-300, 20))}
        await cut((3, 20, 2))
        assert not await cut.rows("offer")
        await cut((4, 20, 2), (2, 20, 1))
        assert not await cut.rows("offer")
        await cut()
        await cut()
        assert await cut.rows("offer") == {((), (-50, 10))}
        assert await cut.rows("ready") == {(2, 4), (3, 6), (4, 8)}
