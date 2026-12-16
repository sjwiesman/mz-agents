from .lab import program, run, trace


@trace
async def test_sticky_scoped_review(workers):
    a, b, c = (1, 1, 2), (1, 2, 2), (2, 2, 2)
    async with run(program("specialists") + program("reviewers"), 4, workers) as cut:
        await cut((1, 1, (a, a)), (1, 2, (a, b)), (1, 3, (a, b)), (1, 4, (c, c)))
        assert await cut.rows("reviewers") == {(1, b), (2, c)}
        await cut((1, 5, (a, a)), (1, 6, (a, a)))
        assert await cut.rows("reviewers") == {(1, b), (2, c)}
        await cut((4, b, ()))
        assert await cut.rows("reviewers") == {(1, a), (2, c)}
        assert not await cut.rows("eligible")
