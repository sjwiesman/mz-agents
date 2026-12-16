from .lab import program, run, trace


@trace
async def test_exchange_or_nothing(workers):
    async with run(program("promotion"), 5, workers) as cut:
        await cut((1, 1, 1), (1, 1, 2), (1, 2, 1), (2, (), 1), (4, (), 1), (3, 1, 1))
        await cut((3, 2, 1))
        assert await cut.rows("plan") == {(1, (1, 1))}
        await cut((3, 1, 1, -1), (3, 1, 2), (2, (), 1, -1), (2, (), 2))
        assert await cut.rows("plan") == {(1, (1, 1))}
        await cut((4, (), 1, -1), (4, (), 2), (5, 1, (1, 1)))
        assert await cut.rows("plan") == {(1, (2, 4)), (2, (1, 4))}
        assert not await cut.rows("committed")
        await cut((3, 1, 2, -1), (3, 2, 1, -1), (3, 1, 1))
        assert not await cut.rows("committed")
        await cut((5, 1, (1, 5)))
        await cut((3, 1, 1, -1))
        assert await cut.rows("committed") == await cut.rows("plan") == {(1, (1, 5))}


@trace
async def test_lost_permission_keeps_hold_but_blocks_dispatch(workers):
    async with run(program("promotion"), 5, workers) as cut:
        await cut((1, 1, 1), (2, (), 1), (4, (), 1), (3, 1, 1))
        await cut((1, 1, 1, -1), (5, 1, (1, 1)))
        assert await cut.rows("plan") == {(1, (1, 1))}
        assert not await cut.rows("committed")
