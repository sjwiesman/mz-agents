"""A run reuses the transition records of the case's latest run: a transition whose step, code version,
incoming state, inputs and read values are those of its record is not run, and the run reports exactly
what a cold run reports."""

from __future__ import annotations

from typing import Any

from hypothesis import given, settings, strategies as st

from mz_workflows import App, Continue, Ctx, ReplayCtx, Stop, Workflow
from mz_workflows.protocol import ObserveCall
from mz_workflows.protocol.identity import call_fingerprint
from mz_workflows.protocol.keys import input_key, result_key, row_key
from mz_workflows.protocol.objects import object_id
from mz_workflows.protocol.verify import fresh_records, verify_invoke
from tests.sdk.replay_oracle import Trace, World, cold_trace
from tests.sdk.test_ctx import CODE, THINGS, do, look

RAN: list[tuple[str, int]] = []
IDS = [f"r{i}" for i in range(13)]


async def positives(r: ReplayCtx, i: int, state: int, ids: list[str]) -> Continue[int] | Stop[int]:
    """Counts the rows of `ids` whose `a` is positive."""
    RAN.append(("positives", i))
    if i == len(ids):
        return Stop(state)
    row = r.rows(THINGS, fields=("a",)).get(ids[i])
    return Continue(state + (1 if row is not None and row.a > 0 else 0))


async def outer(
    r: ReplayCtx, i: int, state: list[int], groups: list[list[str]]
) -> Continue[list[int]] | Stop[list[int]]:
    """Counts each group's positive rows in a nested fold."""
    RAN.append(("outer", i))
    if i == len(groups):
        return Stop(state)
    return Continue([*state, await r.fold("inner", init=0, inputs=groups[i], step=positives)])


async def lengths(r: ReplayCtx, i: int, state: int, words: list[str]) -> Continue[int] | Stop[int]:
    RAN.append(("lengths", i))
    if i == len(words):
        return Stop(state)
    return Continue(state + await r.observe(look, words[i]))


async def asking(r: ReplayCtx, i: int, state: int, _: None) -> Continue[int] | Stop[int]:
    RAN.append(("asking", i))
    if i == 1:
        return Stop(state)
    decision = await r.approval("ok", show={"n": state})
    return Continue(state + (1 if decision.outcome == "approved" else 0))


def app(root: Any) -> App:
    wf = Workflow("w")
    wf.run(root)
    return App([wf], views=[THINGS], observables=[look], actions=[do], code_version=CODE)


async def count_body(ctx: Ctx, inp: Any) -> Any:
    return await ctx.fold("count", init=0, inputs=inp["ids"], step=positives)


def world(rows: dict[str, int], ids: list[str] = IDS) -> World:
    return World({input_key("w", "c1"): {"ids": ids}, **{row_key("s.things", k, "a"): v for k, v in rows.items()}})


class Case:
    """One case run again and again, each run given the latest run's fold records."""

    def __init__(self, body: Any) -> None:
        self.app, self.folds, self.objects = app(body), {}, {}

    def run(self, w: World) -> tuple[Trace, list[tuple[str, int]]]:
        """The incremental run on `w`, checked equal to a cold one, and the transitions it ran. Both are
        sent every key of `w`, so each runs its body once."""
        cold = cold_trace(self.app, "w", "c1", World(w.values, w.events), prefill=True)
        w.objects.update(self.objects)
        RAN.clear()
        trace = cold_trace(self.app, "w", "c1", w, folds=self.folds, prefill=True)
        ran = list(RAN)
        assert trace.normalized == cold.normalized
        self.objects.update(trace.response.objects)
        self.folds = trace.response.folds
        return trace, ran


def test_the_thirteen_transition_fixture_runs_exactly_the_transitions_whose_reads_or_state_changed() -> None:
    rows = {k: 1 for k in IDS}
    case = Case(count_body)
    first, ran = case.run(world(rows))
    assert first.response.output == 13 and ran == [("positives", i) for i in range(14)]

    _, ran = case.run(world(rows))
    assert ran == []  # A clean stopped fold runs no transition.

    rows["r7"] = 2  # Read again, and the state it returns is the one it returned before.
    out, ran = case.run(world(rows))
    assert out.response.output == 13 and ran == [("positives", 7)]

    rows["r7"] = 0  # Its state changes, so every later transition starts from another state.
    out, ran = case.run(world(rows))
    assert out.response.output == 12 and ran == [("positives", i) for i in range(7, 14)]

    del rows["r3"]  # A row that goes is a read whose value changed.
    out, ran = case.run(world(rows))
    assert out.response.output == 11 and ran == [("positives", i) for i in range(3, 14)]


def test_records_are_stored_once_and_a_reused_run_builds_only_a_new_root() -> None:
    case = Case(count_body)
    first, _ = case.run(world({k: 1 for k in IDS}))
    assert len(fresh_records(first.response)) == 14
    again, _ = case.run(world({k: 1 for k in IDS}))
    assert fresh_records(again.response) == [] and len(again.response.objects) <= 1


def test_changed_inputs_run_every_transition() -> None:
    case = Case(count_body)
    case.run(world({k: 1 for k in IDS}))
    _, ran = case.run(world({k: 1 for k in IDS}, ids=IDS[:5]))
    assert ran == [("positives", i) for i in range(6)]


def test_a_nested_fold_reuses_inside_a_transition_that_runs_again() -> None:
    async def body(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("outer", init=[], inputs=[IDS[:4], IDS[4:8], IDS[8:]], step=outer)

    rows = {k: 1 for k in IDS}
    case = Case(body)
    first, ran = case.run(world(rows))
    assert first.response.output == [4, 4, 5] and len(ran) == 4 + 5 + 5 + 6
    _, ran = case.run(world(rows))
    assert ran == []
    rows["r5"] = 0
    out, ran = case.run(world(rows))
    # Outer transition 1 runs again, and its inner fold from the transition that read r5 on. Outer
    # transition 2 starts from another state, and its inner fold, whose inputs and reads are unchanged, is
    # reused whole.
    assert out.response.output == [4, 3, 5]
    assert ran == [("outer", 1), *[("positives", i) for i in range(1, 5)], ("outer", 2), ("outer", 3)]


def test_a_transition_with_an_answered_observation_is_reused() -> None:
    async def body(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("words", init=0, inputs=["ab", "cde"], step=lengths)

    w = World({input_key("w", "c1"): {}})
    for word in ["ab", "cde"]:
        call = ObserveCall(kind="observe", observable="t.look", version="3", args=[word])
        w.values[result_key(call_fingerprint("w", "c1", call))] = {"result": len(word), "error": None}
    case = Case(body)
    first, _ = case.run(w)
    assert first.response.output == 5
    _, ran = case.run(w)
    assert ran == []


def test_a_transition_that_asks_for_an_approval_always_runs() -> None:
    async def body(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("asks", init=0, step=asking)

    case = Case(body)
    w = World({input_key("w", "c1"): {}})
    first, _ = case.run(w)
    assert first.response.status == "pending"
    (approval,) = first.response.approvals
    w.values[result_key(approval.fingerprint)] = {
        "result": {"outcome": "approved", "note": None, "approver": "x", "edited": None},
        "error": None,
    }
    out, ran = case.run(w)
    assert out.response.output == 1 and ("asking", 0) in ran
    _, ran = case.run(w)
    assert ran == [("asking", 0)]


def test_the_runtime_refuses_a_record_whose_reads_are_not_what_was_sent() -> None:
    case = Case(count_body)
    trace, _ = case.run(world({k: 1 for k in IDS}))
    res = trace.response
    assert res.folds == {'[null,[],"count"]': {"$ref": next(iter(res.objects))}}
    request = _request(case, world({k: 1 for k in IDS}))
    assert verify_invoke(case.app.manifest(), request, res) == []

    def forged(change: Any) -> list[str]:
        objects = {}
        for oid, obj in res.objects.items():
            if isinstance(obj, list) and obj and obj[0] == "leaf" and isinstance(obj[1], dict) and obj[1].get("reads"):
                obj = ["leaf", change(dict(obj[1]))]
            objects[oid] = obj
        return verify_invoke(case.app.manifest(), request, res.model_copy(update={"objects": objects}))

    def wrong_digest(rec: dict[str, Any]) -> dict[str, Any]:
        return {**rec, "reads": [[*r[:4], object_id(99)] for r in rec["reads"]]}

    def unread_key(rec: dict[str, Any]) -> dict[str, Any]:
        return {**rec, "reads": [*rec["reads"], [row_key("s.things", "zz", "a"), None, None, None, None]]}

    def other_build(rec: dict[str, Any]) -> dict[str, Any]:
        return {**rec, "build": "elsewhere"}

    def shape(rec: dict[str, Any]) -> dict[str, Any]:
        return {**rec, "extra": 1}

    assert any("does not hold the value sent" in p for p in forged(wrong_digest))
    assert any("is not a read of the run" in p for p in forged(unread_key))
    assert any("build 'elsewhere'" in p for p in forged(other_build))
    assert any("has fields" in p for p in forged(shape))


def _request(case: Case, w: World) -> Any:
    from mz_workflows.protocol.models import InvokeRequest, Snapshot

    values = w.all()
    return InvokeRequest(
        invocation_id="00000000-0000-0000-0000-000000000000",
        code_version=case.app.code_version,
        workflow="w",
        case_id="c1",
        reason="oracle",
        read_at=0,
        snapshot=Snapshot(values=values, absent=[]),
    )


@settings(max_examples=200, deadline=None)
@given(
    runs=st.lists(
        st.dictionaries(st.sampled_from(IDS[:6]), st.integers(-1, 2), max_size=6),
        min_size=1,
        max_size=5,
    ),
    ids=st.lists(st.sampled_from(IDS[:6]), max_size=6),
)
def test_incremental_runs_report_what_cold_runs_report(runs: list[dict[str, int]], ids: list[str]) -> None:
    case = Case(count_body)
    for rows in runs:
        trace, _ = case.run(world(rows, ids=ids))
        assert trace.response.output == sum(1 for k in ids if rows.get(k, 0) > 0)
