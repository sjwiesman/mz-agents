"""Check the generated language, the reference execution and the timing search."""

from concurrent.futures import ThreadPoolExecutor
from random import Random
from unittest.mock import patch

from .programs import generate, prefix, sweep
from .run import Result, run
from .schedule import Edit, Schedule
from .search import attempts


def test_generator_composes_steps_across_calls():
    programs = [generate(Random(seed)) for seed in range(100)]
    # One owner can sleep on either side of a hold, with a freeze two calls down.
    directions = set()
    for blocks in programs:
        if len(blocks) == 3 and "freeze c" in blocks[2]:
            row = dict(blocks=blocks, revision=1, until=10)
            values = {key: {"value": 1} for key in "abc"}
            trace = prefix(row, values, {"a": 1, "c": 1}, 10)
            assert trace.complete
            directions.add(trace.steps.index("sleep") < trace.steps.index("hold"))
    assert directions == {True, False}


def test_shrinking_removes_one_instruction_without_changing_the_original():
    blocks = generate(Random(0))
    row = dict(blocks=blocks, revision=1, until=10)
    plan = Schedule((Edit(0, "app.programs", "x", row),), workload="programs")
    original = plan.dump()
    shorter = [s for s in plan.smaller() if s.edits and s.edits[0].row != row]
    assert len(shorter) == sum(map(len, blocks))
    assert all(Schedule.load(s.dump()) == s for s in shorter)
    assert plan.dump() == original


def test_first_unresolved_step_controls_the_program():
    row = dict(
        blocks=[["if a 1", "hold"], ["optional b", "sleep", "call 2"], ["freeze c", "read b"]], revision=2, until=50
    )
    inputs = {"a": {"value": 1}, "c": {"value": 0}}
    waiting = prefix(row, inputs, {}, 49)
    assert waiting.asleep and not waiting.hold and waiting.output == "2/g1/o-/"
    assert prefix(row, inputs, {}, 50).freeze == "c"
    del inputs["c"]
    assert prefix(row, inputs, {}, 50).missing == "c"
    assert prefix(row, inputs, {"c": 0}, 50).missing == "b"
    inputs["b"] = {"value": 5}
    assert prefix(row, inputs, {"c": 0}, 50).output == "2/g1/o5/s/f0/r5/h/"
    inputs["a"] = {"value": 2}
    assert prefix(row, inputs, {}, 1).output == "2/g2/h/"


def test_sweep_expands_each_control_once_and_skips_missing_inputs():
    plan = Schedule((Edit(0, "app.inputs", "a", {"value": 5}), Edit(11, "app.inputs", "a")), workload="programs")

    def observed(schedule):
        return schedule, Result(boundaries={(10, "a"), (11, "a"), (10, "b")})

    with patch("tests.simulation.search.attempt", observed), ThreadPoolExecutor(2) as pool:
        runs = [s for s, _ in attempts(pool, [plan], 2, None, sweep=1)]
    assert runs[0] == plan
    assert sorted(s.edits[1].at for s in runs[1:]) == [9, 10]


def test_sweep_uses_observed_seal_and_deadline():
    row = dict(blocks=[["read a", "call 1"], ["freeze c", "hold", "sleep"]], revision=1, until=500)
    plan = Schedule(
        (
            Edit(0, "app.programs", "x", row),
            Edit(0, "app.inputs", "a", {"value": 1}),
            Edit(100, "app.inputs", "c", {"value": 7}),
        ),
        workload="programs",
    )
    control = run(plan)
    assert not control.broken, control.broken
    assert control.reached["a generated program acquired a hold during sleep"]
    assert (500, "a") in control.boundaries
    (seal,) = [at for at, key in control.boundaries if key == "c"]
    variants = list(sweep(plan, control.boundaries, 1))
    assert len(variants) == 6
    assert {(e.at, e.key) for s in variants for e in s.edits if e.row is None} == {
        (at + gap, key) for at, key in control.boundaries for gap in (-1, 0, 1)
    }
    for schedule in variants:
        deletion = next(e for e in schedule.edits if e.row is None)
        if deletion.key != "c" or deletion.at == seal:
            continue
        replayed = run(Schedule.load(schedule.dump()))
        assert not replayed.broken, replayed.broken
        assert bool(replayed.reached["a generated program used a seal after withdrawal"]) == (deletion.at > seal)
