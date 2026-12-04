"""`moved` and `holds`: which peeks a run holds from the run before it (DD41)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mz_workflows.protocol.held import holds, inside, moved, within
from mz_workflows.protocol.keys import checkpoint_key, sealed_key

ROW = "row:t/1/f"
OTHER = "row:t/2/f"
ANSWER = "result:" + "0" * 32
TURN = "each:turns:0"


def moves(
    *,
    status: str | None = "pending",
    waits: tuple[str, ...] = (ANSWER,),
    ended: tuple[str, ...] = (),
    premises: Sequence[tuple[str, str | None, Any]],
    now: dict[str, Any],
    sealed: tuple[str, ...] = (),
) -> list[str | None] | None:
    return moved(
        workflow="wf",
        case_id="c",
        status=status,
        suspended_on=waits,
        ended=ended,
        premises=premises,
        now=now,
        sealed=set(sealed).__contains__,
    )


def test_an_answer_to_what_the_run_waited_on_moves_nothing() -> None:
    m = moves(premises=[(ROW, None, "1"), (ANSWER, None, None)], now={ROW: "1", ANSWER: "a"})
    assert m == [] and holds(None, m) and holds(TURN, m)


def test_a_premise_change_moves_its_scope() -> None:
    m = moves(premises=[(ROW, None, "1"), (ANSWER, None, None)], now={ROW: "2", ANSWER: "a"})
    assert m == [None] and not holds(None, m)
    assert holds(TURN, m)  # A peek in an iteration holds while the body's premises move.
    assert moves(premises=[(ROW, None, "1")], now={}) == [None]  # A row that left moved.


def test_a_peek_in_an_iteration_holds_while_its_own_premises_stay() -> None:
    premises = [(OTHER, None, "1"), (ROW, TURN, "1")]
    body_only = moves(premises=premises, now={OTHER: "2", ROW: "1"})  # A later message, read by the body.
    assert holds(TURN, body_only) and holds(f"{TURN}/step:s:x", body_only) and not holds(None, body_only)
    own = moves(premises=premises, now={OTHER: "1", ROW: "2"})
    assert not holds(TURN, own) and not holds(None, own) and holds("each:turns:1", own)


def test_only_a_pending_run_holds_anything() -> None:
    premises = [(ROW, None, "1")]
    for status in ("done", "failed", None):
        m = moves(status=status, premises=premises, now={ROW: "1"})
        assert m is None and not holds(None, m) and not holds(TURN, m)


def test_the_seal_of_a_scope_the_run_ended_is_progress() -> None:
    seal, point = sealed_key("wf", "c", TURN), checkpoint_key("wf", "c", "each:turns")
    premises = [(seal, TURN, None), (point, "each:turns:1", None)]
    now = {seal: {"status": "done"}, point: {"index": 0}}
    assert moves(ended=(TURN,), premises=premises, now=now) == []
    assert moves(premises=premises, now=now) == [TURN, "each:turns:1"]  # It ended no scope.


def test_a_premise_made_in_a_sealed_scope_does_not_move() -> None:
    premises = [(ROW, f"{TURN}/step:s:x", "1")]
    assert moves(premises=premises, now={ROW: "2"}, sealed=(TURN,)) == []
    assert moves(premises=premises, now={ROW: "2"}, sealed=("each:turns:1",)) == [f"{TURN}/step:s:x"]


def test_within_and_inside_read_scope_paths() -> None:
    sealed = {"a", "b/c"}.__contains__
    assert within("a/x/y", sealed) and within("b/c/d", sealed)
    assert not within("b/x", sealed) and not within(None, sealed)
    assert inside("a/b", None) and inside("a/b", "a") and inside("a", "a")
    assert not inside(None, "a") and not inside("ab", "a") and not inside("a", "a/b")
