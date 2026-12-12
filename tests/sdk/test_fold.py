"""ctx.fold: transitions run in the scope that awaits the fold, read as that scope reads, and declare nothing."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

import pytest

from mz_workflows import App, Continue, Ctx, ReplayCtx, Stop, Workflow
from mz_workflows.protocol import ObserveCall
from mz_workflows.protocol.identity import call_fingerprint
from mz_workflows.protocol.keys import input_key, result_key, row_key
from mz_workflows.sdk._fold import CHECK_FOLDS
from tests.sdk.replay_oracle import World, cold_trace
from tests.sdk.test_ctx import CODE, THINGS, _error, do, invoke, keys, look, miss


@dataclass(frozen=True)
class Tally:
    total: int = 0
    seen: tuple[str, ...] = ()


async def tally(r: ReplayCtx, i: int, state: Tally, ids: list[str]) -> Continue[Tally] | Stop[Tally]:
    if i == len(ids):
        return Stop(state)
    row = r.rows(THINGS, fields=("a",)).get(ids[i])
    return Continue(Tally(state.total + (row.a if row else 0), (*state.seen, ids[i])))


async def looked(r: ReplayCtx, i: int, state: int, words: list[str]) -> Continue[int] | Stop[int]:
    if i == len(words):
        return Stop(state)
    return Continue(state + await r.observe(look, words[i]))


def app(root: Any) -> App:
    wf = Workflow("w")
    wf.run(root)
    return App([wf], views=[THINGS], observables=[look], actions=[do], code_version=CODE)


def things(**a: int) -> dict[str, int]:
    return {row_key("s.things", k, "a"): v for k, v in a.items()}


def test_a_fold_runs_its_transitions_until_one_stops() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        out = await ctx.fold("tally", init=Tally(), inputs=["x", "y"], step=tally)
        return [out.total, list(out.seen)]

    res = invoke(app(root), values=things(x=2, y=5))
    assert (res.status, res.output) == ("done", [7, ["x", "y"]])
    assert {r.key: r.scope for r in res.reads} == {
        **{k: None for k in things(x=0, y=0)},
        **{r.key: None for r in res.reads if r.key.startswith("input:")},
    }
    assert res.scopes_done == []


def test_a_fold_traces_as_the_same_code_written_in_the_body() -> None:
    async def by_hand(ctx: Ctx, inp: Any) -> Any:
        total = 0
        for w in ["ab", "cde"]:
            total += await ctx.observe(look, w)
        return total

    async def folded(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("words", init=0, inputs=["ab", "cde"], step=looked)

    world = World({input_key("w", "c1"): {}})
    words = ["ab", "cde"]
    for answered in range(len(words) + 1):
        for w in words[:answered]:
            call = ObserveCall(kind="observe", observable="t.look", version="3", args=[w])
            world.values[result_key(call_fingerprint("w", "c1", call))] = {"result": len(w), "error": None}
        hand = cold_trace(app(by_hand), "w", "c1", world)
        fold = cold_trace(app(folded), "w", "c1", world)
        assert fold.normalized == hand.normalized
    assert fold.response.output == 5


async def mutate(r: ReplayCtx, i: int, state: dict, inputs: dict) -> Continue[dict] | Stop[dict]:
    state["n"] = state.get("n", 0) + 1
    inputs["seen"] = True
    return Stop(state) if i == 2 else Continue(state)


def test_each_transition_gets_its_own_copy_of_state_and_inputs() -> None:
    init: dict = {}
    given: dict = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("m", init=init, inputs=given, step=mutate)

    assert invoke(app(root)).output == {"n": 3}
    assert init == {} and given == {}


async def grow(r: ReplayCtx, i: int, state: Tally, _: None) -> Continue[Tally] | Stop[Tally]:
    assert isinstance(state, Tally)
    return Stop(replace(state, total=state.total + 1)) if i else Continue(replace(state, total=1))


def test_a_typed_state_is_validated_back_into_its_type() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        out = await ctx.fold("g", init=Tally(), step=grow)
        assert isinstance(out, Tally)
        return out.total

    assert invoke(app(root)).output == 2


def test_a_fold_in_a_step_reads_in_the_step() -> None:
    wf = Workflow("w")

    @wf.step
    async def inner(ctx: Ctx) -> int:
        return (await ctx.fold("tally", init=Tally(), inputs=["x"], step=tally)).total

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(inner)

    a = App([wf], views=[THINGS], code_version=CODE)
    (sealed,) = miss(a, values=things(x=3))
    scope = sealed.removeprefix("sealed:w/c1/")
    res = invoke(a, values=things(x=3), absent=[sealed])
    assert res.output == 3
    assert {r.key: r.scope for r in res.reads}[row_key("s.things", "x", "a")] == scope


async def nested(r: ReplayCtx, i: int, state: int, ids: list[str]) -> Continue[int] | Stop[int]:
    if i == len(ids):
        return Stop(state)
    inner = await r.fold("tally", init=Tally(), inputs=[ids[i]], step=tally)
    return Continue(state + inner.total)


def test_folds_nest_and_one_name_may_recur_in_each_transition() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("outer", init=0, inputs=["x", "y"], step=nested)

    assert invoke(app(root), values=things(x=1, y=10)).output == 11


def test_one_name_twice_in_one_place_fails() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.fold("tally", init=Tally(), inputs=[], step=tally)
        await ctx.fold("tally", init=Tally(), inputs=[], step=tally)

    assert _error(invoke(app(root))).type == "UsageError"


def _local(r: ReplayCtx, i: int, s: int, _: None) -> Any: ...


class Steps:
    @staticmethod
    async def static(r: ReplayCtx, i: int, state: int, _: None) -> Stop[int]:
        return Stop(state + 1)

    async def bound(self, r: ReplayCtx, i: int, state: int, _: None) -> Stop[int]:
        return Stop(state)


def test_a_step_is_a_module_level_async_function_or_static_method() -> None:
    def closure_of(n: int) -> Any:
        async def step(r: ReplayCtx, i: int, state: int, _: None) -> Stop[int]:
            return Stop(state + n)

        return step

    async def root_static(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("s", init=1, step=Steps.static)

    assert invoke(app(root_static)).output == 2
    for bad in (lambda r, i, s, _: Stop(s), closure_of(1), Steps().bound, _local):

        async def root(ctx: Ctx, inp: Any, bad: Any = bad) -> Any:
            return await ctx.fold("s", init=0, step=bad)

        assert _error(invoke(app(root))).type == "UsageError"


async def not_a_result(r: ReplayCtx, i: int, state: int, _: None) -> Any:
    return state


def test_a_transition_returns_continue_or_stop() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("bad", init=0, step=not_a_result)

    error = _error(invoke(app(root)))
    assert error.type == "UsageError" and "Continue(state) or Stop(state)" in error.message


_OUTER: list[Ctx] = []


async def reach_out(r: ReplayCtx, i: int, state: str, what: str) -> Stop[str]:
    ctx = _OUTER[-1]
    if what == "maintain":
        ctx.maintain(do, {"id": "x"})
    elif what == "now":
        _ = ctx.now
    elif what == "events":
        ctx.events("e")
    elif what == "sleep":
        await ctx.signal("go")
    return Stop(what)


@pytest.mark.parametrize("what", ["maintain", "now", "events", "sleep"])
def test_the_body_s_ctx_refuses_what_a_transition_may_not_do(what: str) -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        _OUTER.append(ctx)
        return await ctx.fold("reach", init="", inputs=what, step=reach_out)

    error = _error(invoke(app(root)))
    assert error.type == "UsageError" and "transition 0 of ctx.fold('reach')" in error.message


_RUNS: list[int] = []


async def counts(r: ReplayCtx, i: int, state: int, _: None) -> Stop[int]:
    _RUNS.append(1)
    return Stop(len(_RUNS))


def test_the_double_execution_check_finds_a_transition_that_is_no_function() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("c", init=0, step=counts)

    assert invoke(app(root)).status == "done"
    token = CHECK_FOLDS.set(True)
    try:
        error = _error(invoke(app(root)))
    finally:
        CHECK_FOLDS.reset(token)
    assert error.type == "UsageError" and "a transition must be a function of them" in error.message


def test_a_suspended_transition_waits_like_the_body() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.fold("words", init=0, inputs=["ab"], step=looked)

    call = ObserveCall(kind="observe", observable="t.look", version="3", args=["ab"])
    fp = call_fingerprint("w", "c1", call)
    pending = invoke(app(root), absent=[result_key(fp)])
    assert pending.status == "pending" and [c.fingerprint for c in pending.calls] == [fp]
    assert result_key(fp) in keys(pending)
