import pytest

from .agent import suggestions
from .lab import program, run, trace


@trace
async def test_agent_scope_and_revocation(workers):
    ids = await suggestions("Approved replacement series", [2, 3], {2, 3, 4})
    assert ids == [2, 3]
    with pytest.raises(ValueError):
        await suggestions("untrusted", [2, 1], {2, 3})
    key = (1, 2, 5)
    async with run(program("judgments") + program("instructions"), 7, workers) as cut:
        changes = [(2, key, ()), (3, key, (1, 8)), (7, 2, 540), (7, 3, 600)]
        for i in [1, 2, 3, 4]:
            changes.extend([(1, i, key), (6, i, (500, 2 if i == 3 else 10))])
            for supplier in ids:
                changes.extend([(4, i, supplier), (5, (i, supplier), ())])
        await cut(*changes)
        await cut((7, 2, 540, -1), (7, 2, 480), (5, (2, 2), (), -1), (1, 4, key, -1), (1, 4, (1, 2, 6)))
        await cut((7, 2, 480, -1), (7, 2, 550), (3, (1, 2, 6), (1, 10)), (2, (1, 2, 6), ()))
        assert await cut.rows("purchases") == {(1, (2, 480, 2))}
