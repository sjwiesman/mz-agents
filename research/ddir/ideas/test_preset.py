from .lab import program, run, trace


@trace
async def test_reply_requires_no_python_formatter(workers):
    async with run(program("preset"), 2, workers) as cut:
        await cut((1, 1, (10, 70, 70, 0, 100, 101, 102)), (1, 2, (20, 20, 40, 3, 200, 201, 202)), (2, (1, 9), 1))
        assert await cut.rows("holds") == {(1, 70), (2, 40)}
        await cut((2, (1, 10), 1))
        assert await cut.rows("receipt") == {(1, (1, 100, 70))}
        await cut((2, (2, 20), 1), (2, (1, 10), 1, -1))
        assert await cut.rows("receipt") == {(1, (1, 100, 70)), (2, (2, 202, 0))}
        assert not await cut.rows("holds")
        await cut()
        assert len(await cut.rows("receipt")) == 2
