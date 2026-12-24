"""Script a saga with outcomes alone."""

import pytest

from mz_workflows_contracts.protocol.runtime_pb2 import Answer
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.saga import Blocked, Compensated, Pause, Proceed, Reverse, Saga

MINE = Answer(result="1", acquired=True)
THEIRS = Answer(result="1")
FULL = Answer(refusal="full")
LATE = Answer(refusal="too late")
LOST = Answer(unknown="timed out")


def commit(*answers: Answer) -> Saga:
    """Commit a, b and so on, with the handles 1, 2 and so on."""
    saga = Saga()
    for handle, answer in enumerate(answers, 1):
        assert saga.next == Proceed()
        assert saga.committed("abcdef"[handle - 1], handle, answer) is saga.next
    return saga


def test_the_body_goes_on_after_each_receipt():
    assert commit().next == commit(MINE, THEIRS, MINE).next == Proceed()


def test_a_refusal_reverses_the_latest_first():
    saga = commit(MINE, MINE, FULL)
    assert saga.next == Reverse("b", 2)
    assert saga.reversed(THEIRS) == Reverse("a", 1)
    assert saga.reversed(THEIRS) == Compensated("c", "full")


def test_only_what_the_saga_obtained_is_reversed():
    saga = commit(THEIRS, MINE, THEIRS, FULL)
    assert saga.next == Reverse("b", 2)
    assert saga.reversed(THEIRS) == Compensated("d", "full")
    assert commit(THEIRS, FULL).next == Compensated("b", "full")
    assert commit(FULL).next == Compensated("a", "full")


def test_a_refused_compensation_leaves_the_earlier_commits():
    saga = commit(MINE, MINE, FULL)
    assert saga.reversed(LATE) == Blocked("c", "b", "too late")
    with pytest.raises(ProtocolError, match="nothing is being reversed"):
        saga.reversed(THEIRS)


def test_an_unknown_outcome_stops_both_directions():
    saga = commit(MINE, LOST)
    assert saga.next == Pause("timed out")
    with pytest.raises(ProtocolError, match="nothing is being reversed"):
        saga.reversed(THEIRS)

    saga = commit(MINE, MINE, FULL)
    assert saga.reversed(LOST) == Pause("timed out")
    with pytest.raises(ProtocolError, match="nothing is being reversed"):
        saga.reversed(THEIRS)


@pytest.mark.parametrize("answers", [(FULL,), (MINE, FULL), (LOST,)])
def test_nothing_is_committed_after_a_failure(answers):
    saga = commit(*answers)
    stopped = saga.next
    with pytest.raises(ProtocolError, match="has stopped"):
        saga.committed("z", 9, MINE)
    assert saga.next == stopped


def test_a_replay_with_a_settled_outcome_goes_on_from_there():
    assert commit(MINE, LOST).next == Pause("timed out")
    assert commit(MINE, MINE).next == Proceed()
    assert commit(MINE, FULL).next == Reverse("a", 1)


def test_a_missing_outcome_changes_nothing():
    saga = commit(MINE)
    with pytest.raises(ProtocolError, match="no outcome yet"):
        saga.committed("b", 2, Answer())
    assert saga.next == Proceed()
    saga.committed("b", 2, FULL)
    with pytest.raises(ProtocolError, match="no outcome yet"):
        saga.reversed(Answer())
    assert saga.next == Reverse("a", 1)
