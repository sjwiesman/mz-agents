from .lab import run, trace
from .views import IncidentRule


@trace
async def test_report_after_gap_and_reentry(workers):
    policy = IncidentRule(enter=85, clear_below=65, report_after=2)
    async with run(policy.program(), 3, workers) as cut:
        await cut((1, 7, 87), (3, 7, (10, 1)))
        await cut((1, 7, 87, -1), (1, 7, 80))
        await cut((2, 7, ()))
        assert not await cut.rows("reports")
        await cut((2, 7, (), -1))
        await cut((3, 7, (11, 1)))
        await cut()
        await cut((1, 7, 80, -1), (1, 7, 64), (3, 7, (10, 1), -1))
        assert await cut.rows("reports") == {((7, 1), 6)}
        await cut((1, 7, 64, -1), (1, 7, 86))
        await cut()
        await cut()
        assert await cut.rows("evidence") == {((7, 1, 10), 1), ((7, 1, 11), 1), ((7, 8, 11), 1)}
        assert await cut.rows("reports") == {((7, 1), 6), ((7, 8), 10)}


@trace
async def test_sparse_report(workers):
    async with run(IncidentRule(90, 70, 15).program(), 3, workers) as cut:
        await cut((1, 3, 95), (3, 3, (5, 2)))
        await cut.db.request("open\n" + "\n".join(f"seal mw {p} 1001" for p in range(4)) + "\nspin\nshut")
        rows = await cut.db.peek("reports", 1000)
        assert [(u.key, u.value) for u in rows] == [((3, 1), 16)]
