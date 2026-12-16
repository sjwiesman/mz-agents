from .lab import program, run, trace


@trace
async def test_scope_revision_and_expiry(workers):
    q = (1, 7, 3)
    foreign = (2, 7, 3)
    new = (1, 7, 4)
    async with run(program("judgments"), 3, workers) as cut:
        await cut((1, 10, q), (1, 11, q), (1, 12, foreign), (2, q, ()), (2, foreign, ()))
        assert await cut.rows("ask") == {(q, ()), (foreign, ())}
        await cut((3, q, (1, 5)), (3, foreign, (2, 10)))
        assert not await cut.rows("ask")
        assert await cut.rows("cleared") == {(10, q), (11, q)}
        assert await cut.rows("investigate") == {(12, foreign)}
        await cut((1, 10, q, -1), (1, 10, new), (2, new, ()))
        assert await cut.rows("ask") == {(new, ())}
        await cut((2, new, (), -1), (3, new, (1, 12)))
        assert await cut.rows("cleared") == {(11, q)}
        await cut()
        assert await cut.rows("ask") == {(q, ())}
        assert not await cut.rows("cleared")
