from .lab import program, run, trace


@trace
async def test_hysteresis(workers):
    src = "let now = input 0 : ((), int);let readings = input 1 : (int,int);"
    async with run(src + program("latch"), 1, workers) as cut:
        last = None
        for v, want in [(80, False), (90, True), (80, True), (None, True), (70, True), (69, False), (80, False)]:
            changes = [(1, 1, last, -1)] if last is not None else []
            if v is not None:
                changes.append((1, 1, v, 1))
            await cut(*changes)
            assert bool(await cut.rows("latched")) == want
            last = v
