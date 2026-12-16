from itertools import product

from .lab import program, run, trace


@trace
async def test_inference(workers):
    async with run(program("inference"), 2, workers) as cut:
        await cut((1, 1, (1, 900, 10)), (1, 2, (1, 700, 11)), (2, 11, 1), (1, 3, (1, 300, 12)))
        assert await cut.rows("questions") == {(10, (1, 200))}
        await cut((2, 10, 0))
        assert await cut.rows("ready") == {(1, 2)}
        await cut((1, 2, (1, 700, 11), -1))
        assert await cut.rows("questions") == {(12, (1, 300))}


@trace
async def test_all_five_load_lanes(workers):
    # Each of the 1024 independent lanes gets one of four cases per load:
    # known 0 or 1, or hidden 0 or 1. Run the scheduler to quiescence.
    changes = []
    expected = set()
    eager = 0
    hidden = {}
    for lane, states in enumerate(product(range(4), repeat=5)):
        for j, state in enumerate(states):
            i = lane * 5 + j
            changes.append((1, i, (lane, 5 - j, i)))
            if state < 2:
                changes.append((2, i, state))
            else:
                eager += 1
                hidden[i] = state % 2
        if any(v % 2 for v in states):
            expected.add((lane, lane * 5 + next(j for j, v in enumerate(states) if v % 2)))
    async with run(program("inference"), 2, workers) as cut:
        await cut(*changes)
        spent = 0
        for _ in range(5):
            ask = await cut.rows("questions")
            spent += len(ask)
            await cut(*[(2, q, hidden[q]) for q, _ in ask])
        assert not await cut.rows("questions")
        assert await cut.rows("ready") == expected
        assert (spent, eager) == (992, 2560)
