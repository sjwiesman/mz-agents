"""The design's first executable milestone: the 13-transition fixture on the reference evaluator.

Transition i reads `row/i`. Transition 5 records the parity of its row, and proposes the row when it is
over 10; transition 6 resets the parity to zero; transition 12 stops. Each test names the exact
transitions an evaluation must run.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given, settings, strategies as st

from mz_workflows.protocol.forest import Dep, append, blocks, leaf, leaves, split
from mz_workflows.protocol.framed import ABSENT, Ref, digest, same

from .forest_oracle import PENDING, Continue, Reader, Saved, Stop, Store, evaluate, first_invalid

LAST = 12
SEED = "fixture"
INIT: dict[str, Any] = {"i": 0, "parity": 0, "proposal": None}
DONE: dict[str, Any] = {"i": 13, "parity": 0, "proposal": None}


def row(i: int) -> str:
    return f"row/{i}"


def fixture(i: int, state: dict[str, Any], r: Reader) -> Continue | Stop:
    v = r.read(row(i))
    nxt = {**state, "i": i + 1}
    if i == 5:
        nxt["parity"] = v % 2
        if v > 10:
            nxt["proposal"] = v
        if r.read("gate/5") == "stop":
            return Stop(nxt)
    elif i == 6:
        nxt["parity"] = 0
    return Stop(nxt) if i == LAST else Continue(nxt)


def world() -> dict[str, Any]:
    w: dict[str, Any] = {row(i): 2 if i == 5 else i for i in range(LAST + 1)}
    w["gate/5"] = "go"
    w["other"] = 0
    return w


class Loop:
    """One loop evaluated again and again against a changing world, as successive runs of a case would."""

    def __init__(self, w: dict[str, Any], transition: Any = fixture, seed: str = SEED) -> None:
        self.world, self.store, self.saved = w, Store(), Saved()
        self.transition, self.seed = transition, seed

    def run(self, world: dict[str, Any] | None = None) -> list[int]:
        w = self.world if world is None else world
        out = evaluate(self.seed, INIT, self.transition, w, self.saved, self.store)
        self.saved, self.last = out.saved, out
        return out.ran


def started() -> Loop:
    loop = Loop(world())
    assert loop.run() == list(range(LAST + 1))
    assert loop.last.status == "stopped" and loop.last.state == DONE
    return loop


def premises(saved: Saved) -> list[list[Any]]:
    return [d.wire() for b in leaves(saved.used) for d in b.deps]


def test_a_clean_resume_runs_no_transition_and_keeps_its_premises() -> None:
    loop = started()
    before = premises(loop.saved)
    loop.world["other"] = 1
    assert loop.run() == []
    assert loop.last.state == DONE and premises(loop.saved) == before


def test_only_the_earliest_dirty_transition_runs_when_its_output_is_unchanged() -> None:
    loop = started()
    loop.world[row(5)] = 4
    assert loop.run() == [5]
    assert [row(5), True, 4] in premises(loop.saved)
    loop.world[row(5)] = 2  # The new dependency, 4, is what is checked now.
    assert loop.run() == [5]


def test_a_divergence_runs_until_the_state_converges() -> None:
    loop = started()
    loop.world[row(5)] = 3
    assert loop.run() == [5, 6]


def test_an_independent_dirty_transition_after_convergence_runs_too() -> None:
    loop = started()
    loop.world[row(5)], loop.world[row(10)] = 3, 11
    assert loop.run() == [5, 6, 10]


def test_a_divergence_in_proposals_alone_never_converges() -> None:
    """The parity is unchanged, but 5 now proposes: no later state matches, so every later transition runs."""
    loop = started()
    loop.world[row(5)] = 12
    assert loop.run() == list(range(5, LAST + 1))
    assert loop.last.state == {**DONE, "proposal": 12}


def test_a_new_stop_drops_the_old_suffix() -> None:
    loop = started()
    loop.world["gate/5"] = "stop"
    assert loop.run() == [5]
    assert loop.last.state == {"i": 6, "parity": 0, "proposal": None} and loop.saved.candidates == ()
    assert [b.lo for b in leaves(loop.saved.used)] == list(range(6))
    loop.world["gate/5"] = "go"
    assert loop.run() == list(range(5, LAST + 1))  # Nothing past the old stop was kept.


def test_an_unfinished_recomputation_never_runs_a_candidate_and_rechecks_it_on_convergence() -> None:
    loop = started()
    loop.world["gate/5"] = PENDING
    assert loop.run() == [5]
    assert loop.last.status == "waiting" and loop.last.waiting_on == "gate/5"
    assert [b.lo for b in leaves(loop.saved.used)] == list(range(5))
    assert [b.lo for b in leaves(loop.saved.candidates)] == list(range(5, LAST + 1))
    loop.world[row(9)] = 90  # Old 9 changes while 5 waits: a passive candidate, so the run still holds.
    assert first_invalid(loop.saved, loop.world) is None
    assert loop.run() == [5]  # Still waiting: candidate 9 does not run.
    loop.world["gate/5"] = "go on"  # A new answer, with which 5 reaches the state it reached before.
    assert loop.run() == [5, 9]
    assert loop.last.status == "stopped"


def test_what_an_unfinished_transition_read_stays_live() -> None:
    loop = started()
    loop.world["gate/5"] = PENDING
    loop.run()
    assert loop.saved.open == (Dep(row(5), 2),)
    loop.world[row(5)] = 3
    assert first_invalid(loop.saved, loop.world) == 5


def test_a_failed_transition_keeps_its_reads_and_its_prefix() -> None:
    loop = started()
    loop.world[row(5)] = None  # The fixture cannot take the parity of None.
    assert loop.run() == [5]
    assert loop.last.status == "failed" and "TypeError" in (loop.last.error or "")
    assert [b.lo for b in leaves(loop.saved.used)] == list(range(5))
    assert loop.saved.open == (Dep(row(5), None),)
    loop.world[row(5)] = 2
    assert first_invalid(loop.saved, loop.world) == 5
    assert loop.run() == []  # The row is back: the old 5, kept as a candidate, holds again.
    assert loop.last.state == DONE


def test_a_change_before_recording_fails_the_recheck_and_the_next_run_converges() -> None:
    """The worker read a snapshot; a write lands before the run is recorded. The recorded leaf keeps the
    value it saw, the recheck against current values finds it invalid, and the next run repairs it."""
    loop = started()
    snapshot = dict(loop.world)
    snapshot[row(5)] = 4
    assert loop.run(snapshot) == [5]
    live = dict(snapshot)
    live[row(5)] = 3  # Written after the read, before the record.
    assert first_invalid(loop.saved, snapshot) is None
    assert first_invalid(loop.saved, live) == 5
    assert loop.run(live) == [5, 6]
    assert first_invalid(loop.saved, live) is None


def test_a_changed_seed_starts_empty_even_after_a_wait() -> None:
    loop = started()
    a = loop.saved
    loop.seed = "other build"
    loop.world["gate/5"] = PENDING
    assert loop.run() == list(range(6))
    assert all(b.seed == "other build" for b in blocks(loop.saved.used + loop.saved.candidates))
    loop.seed, loop.world["gate/5"] = SEED, "go"
    assert loop.run() == list(range(LAST + 1))  # The saved run is B's: nothing of A's is reused.
    loop.saved = a
    assert loop.run() == []


def test_a_forced_transition_runs_every_time_and_its_neighbours_do_not() -> None:
    def peeks(i: int, state: dict[str, Any], r: Reader) -> Continue | Stop:
        if i == 3:
            r.force()
        return fixture(i, state, r)

    loop = Loop(world(), peeks)
    loop.run()
    assert loop.run() == [3]


def child(j: int, odd: int, r: Reader) -> Continue | Stop:
    odd += r.read(f"c/{j}") % 2
    if j == 2 and r.read("peek") == "yes":
        r.force()
    return Stop(odd) if j == 2 else Continue(odd)


def nesting(i: int, state: dict[str, Any], r: Reader) -> Continue | Stop:
    if i == 3:
        r.read(row(3))
        return Continue({**state, "i": 4, "odd": r.loop("sub", 0, child)})
    return fixture(i, state, r)


def nested_world() -> dict[str, Any]:
    return {**world(), "c/0": 1, "c/1": 1, "c/2": 0, "peek": "no"}


def test_a_dirty_nested_read_reruns_its_parent_and_only_the_dirty_child_transition() -> None:
    loop = Loop(nested_world(), nesting)
    loop.run()
    loop.world["c/1"] = 3  # Still odd: the child converges, and so does its parent.
    assert loop.run() == [3]
    assert loop.last.trace == ["3", "3/sub/1"]
    loop.world["c/1"] = 2  # Even: the child's result changes, and so does every later state.
    loop.run()
    assert loop.last.trace == ["3", "3/sub/1", "3/sub/2", *map(str, range(4, LAST + 1))]


def test_a_forced_nested_transition_forces_its_parent() -> None:
    loop = Loop(nested_world(), nesting)
    loop.world["peek"] = "yes"
    loop.run()
    assert loop.run() == [3]
    assert loop.last.trace == ["3", "3/sub/2"]


def test_dependencies_compare_by_type_and_presence() -> None:
    loop = started()
    loop.world[row(5)] = 2.0  # Equal in Python, a different value: the parity is 0.0, and 6 converges.
    assert loop.run() == [5, 6]


def test_a_transition_cannot_change_what_was_recorded() -> None:
    def mutates(i: int, state: dict[str, Any], r: Reader) -> Continue | Stop:
        if i == 2:
            listed = r.read(row(2))
            listed.append("mutated")
            state["i"] = "mutated"
            return Continue({"i": 3, "parity": 0, "proposal": None})
        return fixture(i, state, r)

    w = world()
    w[row(2)] = []
    loop = Loop(w, mutates)
    loop.run()
    assert w[row(2)] == [] and [row(2), True, []] in premises(loop.saved)
    assert loop.run() == []


def test_without_reuse_every_transition_runs() -> None:
    loop = started()
    out = evaluate(SEED, INIT, fixture, loop.world, loop.saved, loop.store, reuse=False)
    assert out.ran == list(range(LAST + 1)) and same(out.state, loop.last.state)


@pytest.mark.parametrize("h", [16, 64, 1024])
def test_one_isolated_change_visits_logarithmically_many_blocks(h: int) -> None:
    """Given the dirty blocks, which the engines maintain, the reuse walk visits O(log H) blocks."""

    def chain(i: int, state: int, r: Reader) -> Continue | Stop:
        r.read(f"k/{i}")
        return Stop(state + 1) if i == h - 1 else Continue(state + 1)

    w: dict[str, Any] = {f"k/{i}": 0 for i in range(h)}
    store = Store()
    first = evaluate(SEED, 0, chain, w, Saved(), store)
    w[f"k/{h // 2 + 1}"] = 1
    again = evaluate(SEED, 0, chain, w, first.saved, store)
    assert again.ran == [h // 2 + 1] and again.state == h
    assert again.visits <= 8 * math.ceil(math.log2(h + 1)) + 8, again.visits


def test_n_appends_build_fewer_than_2n_blocks() -> None:
    cover: tuple = ()
    for i in range(100):
        cover = append(cover, leaf(SEED, i, f"s{i}", f"s{i + 1}"))
    assert [b.size for b in cover] == [64, 32, 4]
    assert len(list(blocks(cover))) == 197 < 200


def test_split_shares_every_block_off_the_boundary_path() -> None:
    cover: tuple = ()
    for i in range(13):
        cover = append(cover, leaf(SEED, i, f"s{i}", f"s{i + 1}"))
    assert [(b.lo, b.hi) for b in cover] == [(0, 8), (8, 12), (12, 13)]
    before, after = split(cover, 5)
    assert [(b.lo, b.hi) for b in before] == [(0, 4), (4, 5)]
    assert [(b.lo, b.hi) for b in after] == [(5, 6), (6, 8), (8, 12), (12, 13)]
    assert {b.bid for b in before + after} <= {b.bid for b in blocks(cover)}
    assert after[2] is cover[1] and after[3] is cover[2]  # Untouched roots are the same blocks.


def test_append_refuses_what_does_not_continue_the_prefix() -> None:
    a = leaf(SEED, 0, "s0", "s1")
    with pytest.raises(ValueError):
        append((a,), leaf("other", 1, "s1", "s2"))
    with pytest.raises(ValueError):
        append((a,), leaf(SEED, 1, "sX", "s2"))
    with pytest.raises(ValueError):
        append((leaf(SEED, 0, "s0", "s1", stop=True),), leaf(SEED, 1, "s1", "s2"))
    with pytest.raises(ValueError):
        append((), leaf(SEED, 1, "s1", "s2"))


def test_a_leaf_id_covers_its_dependencies_and_their_presence() -> None:
    a = leaf(SEED, 0, "s0", "s1", deps=[Dep("k", None)])
    b = leaf(SEED, 0, "s0", "s1", deps=[Dep("k")])
    c = leaf(SEED, 0, "s0", "s1", deps=[Dep("k", 1)])
    d = leaf(SEED, 0, "s0", "s1", deps=[Dep("k", True)])
    assert len({a.bid, b.bid, c.bid, d.bid}) == 4


def test_framed_values_distinguish_what_json_equality_conflates() -> None:
    distinct = [True, 1, 1.0, "1", None, ABSENT, [], {}, Ref("x"), {"$ref": "x"}, {"a": 1, "b": 2}, {"b": 2, "a": 1},
                Decimal("1.00"), Decimal("0"), Decimal("-0"),
                Decimal("1.00000000000000000000000000001"), Decimal("1.00000000000000000000000000002")]  # fmt: skip
    assert len({digest("t", v) for v in distinct}) == len(distinct)
    assert same(1.10, 1.1) and not same(0.1, 0.10000000000000002)
    assert same(1.0, Decimal("1.0"))  # One JSON number, however it was parsed.
    with pytest.raises(ValueError):
        digest("t", float("nan"))


CHANGES = st.lists(st.tuples(st.integers(0, LAST), st.integers(-3, 14) | st.sampled_from([2.0, None])), max_size=6)


@settings(max_examples=200, deadline=None)
@given(changes=CHANGES)
def test_reuse_decides_what_a_cold_evaluation_decides(changes: list[tuple[int, Any]]) -> None:
    """After each row change, the reused evaluation ends as a cold evaluation of the same world does, in
    status and state, runs no transition before the change or the last unfinished one, and holds."""
    loop = started()
    for i, v in changes:
        loop.world[row(i)] = v
        cold = evaluate(SEED, INIT, fixture, loop.world, Saved(), Store())
        unfinished = sum(b.size for b in loop.saved.used) if loop.last.status != "stopped" else LAST + 1
        ran = loop.run()
        assert loop.last.status == cold.status
        assert same(loop.last.state, cold.state)
        assert all(x >= min(i, unfinished) for x in ran), (i, ran)
        assert first_invalid(loop.saved, loop.world) is None
