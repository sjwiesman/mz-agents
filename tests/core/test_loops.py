"""Run the plan of a loop without a binding."""

import pytest

from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.loops import Range, Reached, Step, Walk, after, range_name


def run(walk: Walk, length: int, trace: list[tuple[int, int]]) -> Reached:
    """Answer every part. A step adds its position to the state, and the last one stops."""
    part = walk.next
    while not isinstance(part, Reached):
        assert part.inputs == "in"
        if isinstance(part, Step):
            trace.append((part.position, 1))
            found = after(part.position, part.position + 1 == length, f"{part.state}{part.position}")
        else:
            trace.append((part.first, part.width))
            found = run(Walk(part.state, part.inputs, part.first, part.width), length, trace)
        part = walk.resume(found)
    return part


@pytest.mark.parametrize("length", range(1, 20))
def test_every_step_runs_once_and_in_order(length):
    trace = []
    end = run(Walk("", "in"), length, trace)
    assert end == Reached(True, length, "".join(map(str, range(length))))
    assert [first for first, width in trace if width == 1] == list(range(length))


def test_ranges_grow_and_split():
    trace = []
    run(Walk("", "in"), 5, trace)
    assert trace == [(0, 1), (1, 1), (2, 2), (2, 1), (3, 1), (4, 4), (4, 2), (4, 1)]


def test_a_part_gets_the_state_of_the_one_before():
    walk = Walk("a", "in")
    assert walk.next == Step(0, "a", "in")
    assert walk.resume(Reached(False, 1, "b")) == Step(1, "b", "in")
    assert walk.resume(Reached(False, 2, "c")) == Range(2, 2, "c", "in")
    assert walk.resume(Reached(False, 4, "d")) == Range(4, 4, "d", "in")
    assert walk.resume(Reached(True, 5, "e")) == walk.next == Reached(True, 5, "e")


def test_a_range_ends_after_its_right_half():
    walk = Walk("a", "in", 4, 4)
    assert walk.next == Range(4, 2, "a", "in")
    assert walk.resume(Reached(False, 6, "b")) == Range(6, 2, "b", "in")
    assert walk.resume(Reached(False, 8, "c")) == Reached(False, 8, "c")


def test_a_stop_skips_the_right_half():
    walk = Walk("a", "in", 2, 2)
    assert walk.next == Step(2, "a", "in")
    assert walk.resume(after(2, True, "b")) == Reached(True, 3, "b")
    with pytest.raises(ProtocolError, match="has ended"):
        walk.resume(Reached(False, 4, "c"))


@pytest.mark.parametrize("width", [-2, 0, 1, 3, 6])
def test_a_range_has_two_equal_halves(width):
    with pytest.raises(ProtocolError, match="power of two"):
        Walk("a", "in", 4, width)


@pytest.mark.parametrize(
    "found", [Reached(False, 4, ""), Reached(True, 4, ""), Reached(False, 5, ""), Reached(True, 7, "")]
)
def test_a_part_ends_inside_its_range(found):
    walk = Walk("a", "in", 4, 4)
    with pytest.raises(ProtocolError, match="wrong position"):
        walk.resume(found)
    assert walk.next == Range(4, 2, "a", "in")


def test_the_name_of_a_range():
    assert range_name("agent$turn") == "agent$turn$range"
