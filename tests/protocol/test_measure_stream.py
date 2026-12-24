"""The stream benchmark counts finished work and measures each side on the traffic it recorded."""

import asyncio

import pytest

from scripts.measure_stream import BUDGET, describe, measure, record, relay, worker


def test_an_exhausted_budget_is_no_throughput():
    runs = asyncio.run(record(BUDGET + 1, complete=False))
    found = describe(runs)
    # Every call but the last has a lookup and an end. The last has a lookup and a gap, and the root suspends.
    assert found["facts"] == 2 * BUDGET + 3
    assert (found["assignments"], found["results"], found["gaps"], found["suspended"]) == (1, BUDGET, 1, 1)


@pytest.mark.parametrize(
    ("children", "budget", "assignments"),
    [(0, 2, 1), (2, 2, 1), (3, 2, 3), (5, 2, 3), (6, 2, 5), (512, BUDGET, 7)],
)
def test_completed_work_has_one_result_for_each_call(children, budget, assignments):
    runs = asyncio.run(record(children, budget))
    found = describe(runs)
    assert (found["assignments"], found["results"]) == (assignments, children + 1)
    # Each interrupted run of the root leaves one call to a run of its own.
    assert found["gaps"] == found["suspended"] == assignments // 2
    assert runs[-1].batches[-1].facts[-1].end.result == "true"


@pytest.mark.parametrize("layer", [worker, relay])
@pytest.mark.parametrize("complete", [False, True])
def test_each_side_runs_alone(layer, complete):
    runs = asyncio.run(record(5, 2, complete=complete))
    found = asyncio.run(measure(layer, runs, 2, repeat=2))
    assert len(found["ms"]) == 2 and found["peak_bytes"] > 0
