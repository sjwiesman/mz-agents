from .lab import program, run, trace


@trace
async def test_tariff_only(workers):
    t, h, v = (9, 1, 1), (9, 2, 4), (9, 1, 2)
    async with run(program("specialists"), 4, workers) as cut:
        await cut((1, 1, (t, h)), (1, 2, (t, h)), (2, t, 1), (3, h, 1))
        assert await cut.rows("certificate_tasks") == {(h, 2)}
        assert not await cut.rows("eligible")
        await cut((4, h, ()), (1, 2, (t, h), -1), (1, 2, (v, h)))
        assert await cut.rows("eligible") == {(1, ())}
        assert await cut.rows("ask_tariff") == {(v, ())}
        assert not await cut.rows("ask_handling")
        await cut((2, v, 0))
        assert await cut.rows("review") == {(2, ())}
