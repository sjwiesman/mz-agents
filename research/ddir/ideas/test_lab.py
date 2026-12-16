from .lab import run, trace


@trace
async def test_consolidated_cut(workers):
    async with run('let t = input 0 : ((), int); let r = input 1 : (int, int); output "live" = r;', 1, workers) as cut:
        await cut((1, 1, 4), (1, 1, 4, -1))
        assert await cut.rows("live") == set()
