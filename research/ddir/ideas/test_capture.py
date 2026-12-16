from .lab import program, run, trace


@trace
async def test_first_branch(workers):
    # Withdrawal and approval at the same instant. The withdrawal wins.
    source = "let now = input 0 : ((), int); let choices = input 1 : (int, (int, int));"
    async with run(source + program("capture"), 1, workers) as cut:
        await cut((1, 42, (2, 4)), (1, 42, (1, 9)), (1, 13, (1, 8)), (1, 13, (1, 8), -1))
        await cut((1, 42, (0, 1)), (1, 42, (1, 9), -1), (1, 13, (2, 7)))
        assert await cut.rows("receipt") == {(42, (1, 9, 1)), (13, (2, 7, 2))}
