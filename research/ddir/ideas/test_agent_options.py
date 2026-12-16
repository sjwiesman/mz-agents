from .agent import suggestions
from .lab import program, run, trace


@trace
async def test_staged_options_compete(workers):
    # Reuse just the resolver body. The catalog has a single unit per option.
    source = program("judgments") + program("agent_options")
    source += "var past" + program("options").split("var past", 1)[1]
    suppliers = await suggestions("Compatible packaging series", [10, 11], {10, 11})
    q = (1, 1, 1)
    async with run(source, 6, workers) as cut:
        changes: list[tuple] = [(4, q, (pref, s)) for pref, s in enumerate(suppliers)]
        for i in (1, 2, 3):
            changes.extend([(1, i, q), (5, (i, 10), 100), (5, (i, 11), 110)])
        await cut(*changes, (2, q, ()), (3, q, (1, 5)))
        assert not await cut.rows("owners")
        # One judgment serves several consumers. Order 1 changes revision
        # exactly when both units become available. The second winner
        # needs its fallback because the preferred unit was taken.
        await cut((1, 1, q, -1), (1, 1, (1, 1, 2)), (6, 100, ()), (6, 110, ()))
        assert await cut.rows("owners") == {(100, (2, 0)), (110, (3, 1))}
        await cut((2, q, (), -1))
        assert await cut.rows("booked") == {(2, 0), (3, 1)}
