from .lab import program, run, trace


@trace
async def test_joint_delegation(workers):
    async with run(program("acyclic"), 2, workers) as cut:
        await cut((1, 1, 2), (2, 2, 3))
        assert await cut.rows("safe_edges") == {(2, 3)}
        await cut((2, 3, 1))
        assert await cut.rows("cycle") == {(1, ()), (2, ()), (3, ())}
        assert not await cut.rows("safe_edges")
        await cut((2, 2, 3, -1))
        assert await cut.rows("safe_edges") == {(3, 1)}
