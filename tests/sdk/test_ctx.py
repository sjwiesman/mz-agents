"""ctx semantics, one behavior per test, through one attempt of an Invocation."""

from __future__ import annotations

import asyncio
import inspect
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import (
    App,
    Budget,
    BudgetExceededError,
    Changes,
    Ctx,
    EffectAbandonedError,
    EffectError,
    EffectFailedError,
    EffectSupersededError,
    EffectTimeoutError,
    EffectUndoneError,
    EffectUnknownError,
    Idempotent,
    MzWorkflowsError,
    Rate,
    UsageError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol import (
    ActFailure,
    ActRequest,
    ErrorInfo,
    InvokeRequest,
    InvokeResponse,
    ObserveCall,
    Ok,
    Replaced,
    ScopeDone,
    Snapshot,
    verify_invoke,
)
from mz_workflows.protocol.identity import (
    approval_fingerprint,
    call_fingerprint,
    commit_effect_id,
    each_chain,
    each_seed,
    effect_id,
    effect_key,
    obligation_id,
)
from mz_workflows.protocol.keys import (
    EVENT_PAGE,
    after_key,
    checkpoint_key,
    child_result_key,
    decision_key,
    event_count_key,
    event_page_key,
    input_key,
    obligation_key,
    outcome_key,
    race_key,
    released_key,
    result_key,
    row_key,
    sealed_key,
)
from mz_workflows.protocol.models import Held
from mz_workflows.sdk._scopes import step_scope
from mz_workflows.sdk.invoke import Invocation, Miss, run_act


def row_commit_id(action: str, key: str, workflow: str, row: str, issue: int = 0) -> str:
    """The ID of the commit of `action` on `key` with `once_per="row"`, the default, for the row `row`."""
    return commit_effect_id(obligation_id(action, key, {"workflow": workflow, "row": row}), issue)


T0 = 1_793_905_200_000
CODE = "test"


class Args(BaseModel):
    id: str
    n: int


class Thing(BaseModel):
    a: Any = None
    b: Any = None


class Flag(BaseModel):
    note: Any = None


THINGS = view("s.things", key="id", row=Thing)
FLAGS = view("s.flags", key="on", row=Flag)


@action("act.do", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def do(args: Args, idempotency_key: str) -> None: ...


class Ref(BaseModel):
    ref: str


@action("act.done", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def done(args: Args, idempotency_key: str) -> Ref:
    raise NotImplementedError


@observable("t.look", version="3")
async def look(q: str) -> int:
    return len(q)


@observable("t.ask", version="1")
async def ask(prompt: str) -> Any: ...


def asked(prompt: str) -> ObserveCall:
    """The request `ctx.observe(ask, prompt)` makes."""
    return ObserveCall(kind="observe", observable="t.ask", version="1", args=[prompt])


def build(root: Any) -> App:
    """An app serving workflow `w` (started cases, two views, `root` as its
    body) and child-only workflow `kid`."""
    wf = Workflow("w")
    wf.run(root)

    kid = Workflow("kid")

    @kid.run
    async def only(ctx: Ctx, inp: Any) -> Any:
        return inp

    return App([wf, kid], actions=[do, done], observables=[look, ask], views=[THINGS, FLAGS], code_version=CODE)


def attempt(
    app: App,
    *,
    values: dict | None = None,
    absent: Sequence[str] = (),
    timers: dict | None = None,
    read_at: int = T0,
    outcomes: bool = True,
    held: Sequence[Held] = (),
) -> InvokeResponse | Miss:
    """One attempt of an invocation of workflow "w" on the snapshot given. With `outcomes`, an `outcome:`,
    `released:` or `obligation:` key the test does not give is absent, as for an effect never sent: an
    attempt that misses one is given it as absent and the body runs again."""
    req = InvokeRequest(
        invocation_id=str(uuid.uuid4()),
        code_version=CODE,
        workflow="w",
        case_id="c1",
        reason="test",
        read_at=read_at,
        snapshot=Snapshot(values={input_key("w", "c1"): {"x": 1}, **(values or {})}, absent=list(absent)),
        timers=timers or {},
        held=list(held),
    )
    invocation = Invocation(app, req)
    while True:
        res = invocation.attempt()
        if not isinstance(res, Miss):
            problems = verify_invoke(app.manifest(), invocation.request, res)
            assert problems == [], "every response must pass the runtime's checks"
            return res
        unsent = [k for k in res.keys if k.startswith(("outcome:", "released:", "obligation:"))]
        if not outcomes or not unsent:
            return res
        invocation.add({}, unsent)


def invoke(app: App, **snapshot: Any) -> InvokeResponse:
    """The answer of `attempt`, which must not miss a key."""
    res = attempt(app, **snapshot)
    assert isinstance(res, InvokeResponse), f"the body missed {res.keys}"
    return res


def miss(app: App, **snapshot: Any) -> list[str]:
    """The keys `attempt` missed, which it must."""
    res = attempt(app, **snapshot)
    assert isinstance(res, Miss), f"the body answered {res.status}"
    return res.keys


def _present(row: Thing | None) -> Thing:
    assert row is not None
    return row


def _error(res: InvokeResponse) -> ErrorInfo:
    assert res.error is not None
    return res.error


def keys(res: InvokeResponse) -> list[str]:
    return [r.key for r in res.reads]


# --- misses, pending, failed ------------------------------------------------------


def test_all_batches_unknown_keys_into_one_miss() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.all(ctx.observe(ask, "a"), ctx.observe(ask, "b"), None)

    ep = build(root)
    missing = miss(ep)
    assert len(missing) == 2

    res = invoke(ep, absent=missing)
    assert res.status == "pending" and len(res.calls) == 2
    assert {result_key(c.fingerprint) for c in res.calls} <= set(keys(res))


def test_answered_calls_return_and_are_not_reemitted() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        a, b = await ctx.all(ctx.observe(ask, "a"), ctx.observe(ask, "b"))
        return [a, b]

    ep = build(root)
    missing = miss(ep)
    res = invoke(ep, values={k: {"result": k[-4:], "error": None} for k in missing})
    assert res.status == "done" and res.output == [missing[0][-4:], missing[1][-4:]] and res.calls == []


def test_except_exception_cannot_swallow_suspension() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            return await ctx.observe(ask, "a")
        except Exception:  # noqa: BLE001 - the point of the test
            return "swallowed"

    ep = build(root)
    missing = miss(ep)
    assert invoke(ep, absent=missing).status == "pending"


def test_user_error_fails_with_reads_only() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS, fields=("a",)).get("k1")
        raise ValueError("boom")

    ep = build(root)
    k = row_key("s.things", "k1", "a")
    res = invoke(ep, values={k: 1})
    assert res.status == "failed" and _error(res).type == "ValueError" and "boom" in _error(res).message
    assert keys(res) == [input_key("w", "c1"), k]


def test_absent_input_suspends_without_running_the_body() -> None:
    """An absent `input:` key means the case is not visible at `read_at`. The
    body does not run on nothing: the run is pending with the input read alone,
    so no child is declared from a missing input."""
    ran: list[Any] = []

    async def root(ctx: Ctx, inp: Any) -> Any:
        ran.append(inp)
        return await ctx.child("kid", "k", {"from": inp})

    ep = build(root)
    req = InvokeRequest(
        invocation_id=str(uuid.uuid4()),
        code_version=CODE,
        workflow="w",
        case_id="c1",
        reason="test",
        read_at=T0,
        snapshot=Snapshot(absent=[input_key("w", "c1")]),
        timers={},
    )
    res = Invocation(ep, req).attempt()
    assert isinstance(res, InvokeResponse)
    assert verify_invoke(ep.manifest(), req, res) == []
    assert res.status == "pending" and keys(res) == [input_key("w", "c1")]
    assert res.children == [] and res.effects == [] and ran == []


def test_null_input_is_none() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return {"inp": inp}

    res = invoke(build(root), values={input_key("w", "c1"): None})
    assert res.status == "done" and res.output == {"inp": None}


def test_awaiting_foreign_io_fails() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await asyncio.sleep(0)

    ep = build(root)
    res = invoke(ep)
    assert res.status == "failed" and _error(res).type == "UsageError"


def test_sync_steps_work() -> None:
    def root(ctx: Ctx, inp: Any) -> Any:
        return {"got": inp}

    ep = build(root)
    assert invoke(ep).output == {"got": {"x": 1}}


# --- reads ---------------------------------------------------------------------------


def test_read_projection_and_absence() -> None:
    seen: dict = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        row = ctx.rows(THINGS, fields=("a",)).get("k1")
        assert row is not None
        seen["a"] = row.a
        with pytest.raises(AttributeError):
            row.b  # noqa: B018
        seen["missing"] = ctx.rows(THINGS, fields=("a",)).get("k2")
        return None

    ep = build(root)
    res = invoke(ep, values={row_key("s.things", "k1", "a"): None}, absent=[row_key("s.things", "k2", "a")])
    assert res.status == "done"
    assert seen == {"a": None, "missing": None}  # Present JSON null vs absent row.


def test_reading_an_undeclared_column_fails() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS, fields=("secret",)).get("k1")

    ep = build(root)
    res = invoke(ep)
    assert res.status == "failed" and _error(res).type == "UsageError"


def test_bool_keys_render_like_sql_text() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(FLAGS, fields=("note",)).get(True)

    ep = build(root)
    assert miss(ep) == [row_key("s.flags", "true", "note")]


def _events(name: str, payloads: list[Any]) -> dict[str, Any]:
    """The `event_count:` and `event_page:` values of case c1's stream `name` holding `payloads`."""
    out: dict[str, Any] = {event_count_key("w", "c1", name): len(payloads)} if payloads else {}
    for start in range(0, len(payloads), EVENT_PAGE):
        out[event_page_key("w", "c1", name, start // EVENT_PAGE)] = payloads[start : start + EVENT_PAGE]
    return out


def test_events_default_to_empty() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return ctx.events("ping")

    ep = build(root)
    assert invoke(ep, absent=[event_count_key("w", "c1", "ping")]).output == []
    assert invoke(ep, values=_events("ping", [1, 2])).output == [1, 2]


# --- time ------------------------------------------------------------------------------


def test_sleep_deadline_is_carried_forward() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.sleep(timedelta(days=2), name="nudge")

    ep = build(root)
    k = after_key("w", "c1", "nudge")
    first = invoke(ep, absent=[k])
    assert first.status == "pending" and first.reads[-1].fire_at == T0 + 2 * 86_400_000
    later = invoke(ep, absent=[k], timers={k: T0 + 5}, read_at=T0 + 3_600_000)
    assert later.reads[-1].fire_at == T0 + 5  # A re-run cannot push its own deadline back.
    assert invoke(ep, values={k: {"fired_at": T0 + 5}}).status == "done"


def test_sleep_until_takes_its_deadline_from_the_datetime_not_timers() -> None:
    when = datetime.fromtimestamp(T0 / 1000 + 86_400, UTC)

    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.sleep_until(when, name="later")

    k = after_key("w", "c1", "later")
    assert invoke(build(root), absent=[k], timers={k: T0 + 5}).reads[-1].fire_at == T0 + 86_400_000


# --- approvals ----------------------------------------------------------------------------


def test_approval_identity_is_material_only() -> None:
    def root_for(rationale: str):
        async def root(ctx: Ctx, inp: Any) -> Any:
            return await ctx.approval("refund", show={"amount": 3, "why": rationale}, material=("amount",))

        return root

    fps = set()
    for why in ("damaged", "arrived damaged"):
        ep = build(root_for(why))
        missing = miss(ep)
        res = invoke(ep, absent=missing)
        assert res.approvals[0].show == {"amount": 3, "why": why}
        fps.add(res.approvals[0].fingerprint)
    assert fps == {approval_fingerprint("w", "c1", "refund", {"amount": 3})}


def test_approval_timeout_and_answer() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        d = await ctx.approval("ok", show={"n": 1}, timeout=timedelta(hours=4))
        return d.outcome

    ep = build(root)
    race = race_key("w", "c1", "ok")
    assert miss(ep) == [race]
    pending = invoke(ep, absent=[race])
    assert pending.reads[-1].fire_at == T0 + 4 * 3_600_000
    assert invoke(ep, values={race: {"timed_out": True}}).output == "timed_out"
    answer = {"result": {"outcome": "approved", "note": None, "approver": "ann", "edited": None}, "error": None}
    assert invoke(ep, values={race: answer}).output == "approved"


def test_suspended_on_names_what_the_body_waits_for() -> None:
    """A pending run reports the keys whose values made it wait: every awaited answer of a gather, the race
    key of a timed wait, and the row of a `rows[key]`, never the keys it merely read."""

    async def gathered(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS).get("k1")
        return await ctx.all(ctx.observe(look, "a"), ctx.approval("ok", show={"n": 1}, timeout=timedelta(hours=1)))

    ep = build(gathered)
    absent: list[str] = []
    while isinstance(res := attempt(ep, absent=absent), Miss):
        absent += res.keys
    (call,) = res.calls
    assert res.status == "pending"
    assert res.suspended_on == [result_key(call.fingerprint), race_key("w", "c1", "ok")]

    async def getter(ctx: Ctx, inp: Any) -> Any:
        return ctx.rows(THINGS, fields=("a",))["k1"]

    ep = build(getter)
    res = invoke(ep, absent=[row_key("s.things", "k1", "a")])
    assert res.suspended_on == [row_key("s.things", "k1", "a")]


# --- effects --------------------------------------------------------------------------------


def test_commit_emits_one_effect_per_identity() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        h = ctx.commit(do, {"id": "k1", "n": 5})
        ctx.commit(do, Args(id="k1", n=5))  # The same effect twice is one emission.
        return h.effect_id

    res = invoke(build(root))
    assert res.status == "done" and len(res.effects) == 1 and res.output == res.effects[0].effect_id


def outcome(state: str, result: Any = None, error: str | None = None) -> dict:
    return {"state": state, "result": result, "error": error}


def test_awaiting_an_effect_returns_its_result() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            return await ctx.commit(done, {"id": "k1", "n": 1})
        except EffectError as e:
            return e.state

    ep = build(root)
    base = row_key("s.things", "k1", "a")
    args = {"id": "k1", "n": 1}
    k = outcome_key(row_commit_id("act.done", effect_key(["id"], args), "w", "c1"))
    assert k in miss(ep, values={base: 0}, outcomes=False)
    assert invoke(ep, values={base: 0}, absent=[k]).status == "pending"
    assert invoke(ep, values={base: 0, k: outcome("confirmed", {"ref": "r-1"})}).output == {"ref": "r-1"}
    for state in ("failed", "superseded"):
        assert invoke(ep, values={base: 0, k: outcome(state, error="boom")}).output == state


def test_an_unknown_effect_waits_for_an_operators_decision() -> None:
    mode: list[Any] = ["wait"]

    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            return await ctx.commit(done, {"id": "k1", "n": 1}, on_unknown=mode[0])
        except EffectAbandonedError as e:
            return f"abandoned by {e.decided_by}"
        except EffectError as e:
            return e.state

    ep = build(root)
    base = row_key("s.things", "k1", "a")
    args = {"id": "k1", "n": 1}
    eid = row_commit_id("act.done", effect_key(["id"], args), "w", "c1")
    unknown = {base: 0, outcome_key(eid): outcome("unknown", error="boom")}
    d = decision_key(eid)

    waiting = invoke(ep, values=unknown, absent=[d])
    assert waiting.status == "pending" and waiting.suspended_on == [d]
    taken = invoke(ep, values={**unknown, d: {"choice": "done", "result": {"ref": "r-9"}, "decided_by": "ann"}})
    assert taken.output == {"ref": "r-9"}
    abandoned = invoke(ep, values={**unknown, d: {"choice": "abandon", "result": None, "decided_by": "ann"}})
    assert abandoned.output == "abandoned by ann"

    nxt = row_commit_id("act.done", effect_key(["id"], args), "w", "c1", 1)
    reissued = invoke(ep, values={**unknown, d: {"choice": "reissue", "decided_by": "ann"}}, absent=[outcome_key(nxt)])
    assert reissued.status == "pending"
    assert [(e.effect_id, e.issue, e.reissue_of) for e in reissued.effects] == [(nxt, 1, eid)]
    again = {**unknown, d: {"choice": "reissue"}, outcome_key(nxt): outcome("confirmed", {"ref": "r-2"})}
    assert invoke(ep, values=again).output == {"ref": "r-2"}

    mode[0] = "raise"
    assert invoke(ep, values=unknown).output == "unknown"


def test_reissue_refuses_an_effect_that_may_have_written() -> None:
    errors = [EffectUnknownError("e" * 32, "unknown"), EffectAbandonedError("e" * 32, "unknown")]
    for error in errors:

        async def root(ctx: Ctx, inp: Any, error: Any = error) -> Any:
            ctx.maintain(book, {"id": "b", "n": 1}, reissue=error)

        assert "only an operator reissues it" in _error(invoke(_with_book(root))).message


def test_an_unawaited_effect_is_fire_and_forget() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.commit(do, {"id": "k1", "n": 1})
        return "sent"

    res = invoke(build(root))
    assert res.status == "done" and res.output == "sent" and len(res.effects) == 1


def _with_book(root: Any) -> App:
    wf = Workflow("w")
    wf.run(root)
    return App([wf], actions=[do, book, cancel], code_version=CODE)


def test_maintain_declares_an_args_scoped_effect_with_its_commit_time() -> None:
    args = {"id": "k1", "n": 1}

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, args, commit_after=timedelta(days=1))
        return "held"

    (eff,) = invoke(_with_book(root)).effects
    assert eff.effect_id == effect_id("act.book", effect_key(["id"], args), args)
    assert (eff.mode, eff.commit_after_ms, eff.commit_at_ms) == ("maintain", 86_400_000, None)


def test_commit_is_once_per_case_and_key() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.commit(do, {"id": "k1", "n": 1})
        return "sent"

    (eff,) = invoke(build(root)).effects
    key = effect_key(["id"], {"id": "k1", "n": 1})
    assert (eff.effect_id, eff.mode) == (row_commit_id("act.do", key, "w", "c1"), "commit")


def test_commit_converts_the_effect_the_run_maintains() -> None:
    args = {"id": "k1", "n": 1}

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, args)
        ctx.commit(book, args)
        return "kept"

    (eff,) = invoke(_with_book(root)).effects
    assert (eff.effect_id, eff.mode) == (effect_id("act.book", effect_key(["id"], args), args), "commit")


def test_maintain_and_commit_misuse_raise() -> None:
    async def no_undo(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(do, {"id": "k1", "n": 1})

    async def both_times(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, {"id": "k1", "n": 1}, commit_after=timedelta(days=1), commit_at=datetime.now(UTC))

    async def naive(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, {"id": "k1", "n": 1}, commit_at=datetime(2030, 1, 1))

    async def other_args(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, {"id": "k1", "n": 1})
        ctx.commit(book, {"id": "k1", "n": 2})

    for root in (no_undo, both_times, naive, other_args):
        assert _error(invoke(_with_book(root))).type == "UsageError", root.__name__


def test_maintain_inside_a_step_raises() -> None:
    wf = Workflow("w")

    @wf.step
    async def decide(ctx: Ctx, n: int) -> int:
        ctx.maintain(book, {"id": "k1", "n": n})
        return n

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(decide, 1)

    ep = App([wf], actions=[book, cancel], code_version=CODE)
    res = invoke(ep, absent=[sealed_key("w", "c1", step_scope(decide, (1,)))])
    assert _error(res).type == "UsageError" and "inside a step" in _error(res).message


def test_effect_timeout_raises_when_the_race_times_out() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            await ctx.commit(do, {"id": "k1", "n": 1}, timeout=timedelta(minutes=5))
            return "confirmed"
        except EffectTimeoutError as e:
            return e.state

    ep = build(root)
    base = row_key("s.things", "k1", "a")
    (race,) = miss(ep, values={base: 0})
    assert race.startswith("race:")
    assert invoke(ep, values={base: 0}, absent=[race]).reads[-1].fire_at == T0 + 300_000
    assert invoke(ep, values={base: 0, race: {"timed_out": True}}).output == "timed_out"
    assert invoke(ep, values={base: 0, race: outcome("confirmed")}).output == "confirmed"


class SoldOut(Exception):
    pass


def test_permanent_exception_types() -> None:
    @action("act.sell", key=("id",), permanent=(SoldOut,), idempotency=Idempotent(ttl=timedelta(hours=1)))
    async def sell(args: Args, idempotency_key: str) -> None:
        raise SoldOut("none left")

    ep = App([], actions=[sell], code_version=CODE)
    args = {"id": "k1", "n": 1}
    eid = effect_id("act.sell", effect_key(["id"], args), args)
    req = ActRequest(workflow="w", action="act.sell", effect_id=eid, idempotency_key=eid, args=args, attempt=1)
    out = asyncio.run(run_act(ep, req))
    assert isinstance(out, ActFailure) and out.error_class == "permanent"


# --- children -----------------------------------------------------------------------


def test_child_is_emitted_and_awaited() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.child("kid", "k9", {"q": 1})

    ep = build(root)
    k = child_result_key("kid", "k9")
    res = invoke(ep, absent=[k])
    assert res.status == "pending" and res.children[0].input == {"q": 1}
    done = {"status": "done", "output": {"verdict": "ok"}, "error": None, "input": {"q": 1}}
    assert invoke(ep, values={k: done}).output == {"verdict": "ok"}


def test_undeclared_child_fails() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.child("stranger", "k9")

    ep = build(root)
    assert _error(invoke(ep)).type == "UsageError"


def test_observe_call() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.observe(look, "abc", expire_after=timedelta(minutes=10))

    ep = build(root)
    missing = miss(ep)
    res = invoke(ep, absent=missing)
    call = res.calls[0].request
    assert (call.observable, call.version, call.args, call.expire_after_ms) == ("t.look", "3", ["abc"], 600_000)
    assert invoke(ep, values={missing[0]: {"result": 3, "error": None}}).output == 3
    assert _error(invoke(ep, values={missing[0]: {"result": None, "error": "down"}})).type == "ObservableError"


def test_sets_fail_the_run() -> None:
    """Sets serialize in hash order, which differs between processes, so an
    identity built from one would change on restart (review issue 1)."""

    def tool_arg() -> Any:
        async def root(ctx: Ctx, inp: Any) -> Any:
            return await ctx.observe(look, {"a", "b"})

        return root

    def output() -> Any:
        async def root(ctx: Ctx, inp: Any) -> Any:
            return {"tags": frozenset({"a"})}

        return root

    for make in (tool_arg, output):
        res = invoke(build(make()))
        assert res.status == "failed" and _error(res).type == "UsageError"
        assert "sets are not allowed" in _error(res).message


def test_values_without_a_json_form_fail_the_run() -> None:
    """NaN in a response would fail in the worker, which the runtime
    retries forever (review issue 3)."""

    def output() -> Any:
        async def root(ctx: Ctx, inp: Any) -> Any:
            return {"score": float("nan")}

        return root

    def log() -> Any:
        async def root(ctx: Ctx, inp: Any) -> Any:
            ctx.log("scored", score=float("inf"))

        return root

    for make in (output, log):
        res = invoke(build(make()))
        assert res.status == "failed" and "NaN or Infinity" in _error(res).message and res.logs == []


def test_naive_sleep_until_fails_the_run() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.sleep_until(datetime(2026, 11, 17), name="later")

    res = invoke(build(root))
    assert res.status == "failed" and "timezone-aware" in _error(res).message


def test_materialize_timestamps_become_rfc3339() -> None:
    from mz_workflows.sdk.jsonable import normalize_world

    assert normalize_world("2026-11-17 00:00:00+00") == "2026-11-17T00:00:00+00:00"
    assert normalize_world("2026-11-17 06:30:00.25-05:30") == "2026-11-17T06:30:00.25-05:30"
    assert normalize_world("2026-11-17 06:30:00") == "2026-11-17T06:30:00"
    assert normalize_world("not 2026-11-17 00:00:00") == "not 2026-11-17 00:00:00"
    assert datetime.fromisoformat(normalize_world("2026-11-17 00:00:00+00")).utcoffset() == timedelta(0)

    async def root(ctx: Ctx, inp: Any) -> Any:
        return _present(ctx.rows(THINGS, fields=("a",)).get("k1")).a

    ep = build(root)
    assert (
        invoke(ep, values={row_key("s.things", "k1", "a"): "2026-11-17 00:00:00+00"}).output
        == "2026-11-17T00:00:00+00:00"
    )


# --- review issue 2: checks read views merged from several workflows ---------------


class Ship(BaseModel):
    id: str


class ShipRef(BaseModel):
    carrier_ref: str | None = None


class ShipEta(BaseModel):
    eta: str | None = None


SHIP_A = view("s.ship", key="id", row=ShipRef)
SHIP_B = view("s.ship", key="id", row=ShipEta)


def _shared_relation_app() -> App:
    @action("ship.send", key=("id",))
    def send(args: Ship, idempotency_key: str) -> None: ...

    @send.hold_while
    def unsent(ctx: Ctx, args: Ship) -> bool:
        row = ctx.rows(SHIP_A).get(args.id)  # Only carrier_ref, though the merged view also has eta.
        return row is None or row.carrier_ref is None

    w1, w2 = Workflow("w1"), Workflow("w2")
    for w in (w1, w2):
        w.run(lambda ctx, inp: None)
    return App([w1, w2], actions=[send], views=[SHIP_A, SHIP_B], code_version=CODE)


def test_a_check_reads_a_relation_two_workflows_declare_differently() -> None:
    ep = _shared_relation_app()
    eid = "a" * 32
    ref = row_key("s.ship", "s-1", "carrier_ref")

    def run(values: dict, absent: Sequence[str] = ()) -> InvokeResponse | Miss:
        req = InvokeRequest(
            invocation_id=str(uuid.uuid4()),
            code_version=CODE,
            workflow="hold:ship.send",
            case_id=eid,
            reason="test",
            read_at=T0,
            snapshot=Snapshot(
                values={input_key("hold:ship.send", eid): {"effect_id": eid, "args": {"id": "s-1"}}, **values},
                absent=list(absent),
            ),
        )
        res = Invocation(ep, req).attempt()
        assert isinstance(res, Miss) or verify_invoke(ep.manifest(), req, res) == []
        return res

    assert run({}) == Miss([ref])  # The read records only the field it asked for.
    held = run({ref: "TRK-1"})
    assert isinstance(held, InvokeResponse) and held.output is False
    released = run({}, absent=[ref])
    assert isinstance(released, InvokeResponse) and released.output is True


def test_unregistered_view_raises() -> None:
    stranger = view("s.things", key="id", row=Flag)

    async def root(ctx: Ctx, inp: Any) -> Any:
        return ctx.rows(stranger).get("k1")

    res = invoke(build(root))
    assert res.status == "failed" and _error(res).type == "UsageError" and "not registered" in _error(res).message


def test_a_relation_has_one_key_across_views() -> None:
    w = Workflow("w")
    w.run(lambda ctx, inp: None)
    with pytest.raises(UsageError, match="one key"):
        App([w], views=[view("s.t", key="a", row=Thing), view("s.t", key="b", row=Flag)], code_version=CODE)


def test_view_row_must_be_a_model() -> None:
    with pytest.raises(UsageError, match="pydantic model"):
        view("s.t", key="a", row=dict)  # ty: ignore[invalid-argument-type]


# --- the Python API ------------------------------------------------------------------


def test_read_returns_model() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        thing = ctx.rows(THINGS).get("k1")
        part = ctx.rows(THINGS, fields=("a",)).get("k1")
        assert isinstance(thing, Thing) and (thing.a, thing.b) == (7, None)
        assert isinstance(part, Thing) and part.a == 7
        with pytest.raises(AttributeError):
            part.b  # noqa: B018
        return thing.a

    a, b = row_key("s.things", "k1", "a"), row_key("s.things", "k1", "b")
    res = invoke(build(root), values={a: 7}, absent=[b])
    assert res.status == "done" and res.output == 7 and {a, b} <= set(keys(res))


def test_get_suspends_when_absent() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return ctx.rows(THINGS, fields=("a",))["k1"].a

    a = row_key("s.things", "k1", "a")
    res = invoke(build(root), absent=[a])
    assert res.status == "pending" and a in keys(res)
    assert invoke(build(root), values={a: 3}).output == 3


def test_rows_get_takes_a_default_and_in_tells_whether_a_row_exists() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        things = ctx.rows(THINGS, fields=("a",))
        return [things.get("k2", "none"), "k1" in things, "k2" in things]

    a1, a2 = row_key("s.things", "k1", "a"), row_key("s.things", "k2", "a")
    res = invoke(build(root), values={a1: 1}, absent=[a2])
    assert res.status == "done" and res.output == ["none", True, False]
    assert {a1, a2} <= set(keys(res))


def test_rows_cannot_be_iterated() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return list(ctx.rows(THINGS))

    res = invoke(build(root))
    assert res.status == "failed" and _error(res).type == "TypeError" and "read by key" in _error(res).message


def test_a_view_needs_a_key() -> None:
    with pytest.raises(UsageError, match="key= must name the key column"):
        view("s.policy", key=None, row=Flag)  # ty: ignore[invalid-argument-type]


def test_a_pending_that_is_never_awaited_fails_the_run() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.sleep(timedelta(hours=1), name="nap")  # forgot await
        return "done"

    res = invoke(build(root))
    assert res.status == "failed" and "never awaited" in _error(res).message
    assert "ctx.sleep(...) at test_ctx.py:" in _error(res).message


def test_items_awaited_through_all_count_as_awaited() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        a, b = ctx.observe(ask, "a"), ctx.observe(ask, "b")
        return list(await ctx.all(a, b))

    fa = call_fingerprint("w", "c1", asked("a"))
    fb = call_fingerprint("w", "c1", asked("b"))
    res = invoke(build(root), values={result_key(fa): {"result": "A"}, result_key(fb): {"result": "B"}})
    assert res.status == "done" and res.output == ["A", "B"]


def test_unresolvable_annotations_fail_at_startup() -> None:
    def make() -> Any:
        class Local(BaseModel):
            x: int

        async def root(ctx: Ctx, inp: Local) -> Any: ...

        return root

    with pytest.raises(UsageError, match="annotations"):
        build(make())


def test_declarations_are_callable_and_keep_their_metadata() -> None:
    assert asyncio.run(look("abcd")) == 4
    assert look.__name__ == "look" and look.__qualname__ == "look" and look.__module__ == __name__
    assert look.__wrapped__ is not None and inspect.signature(look).parameters.keys() == {"q"}
    assert do.__name__ == "do" and do.name == "act.do"


def test_effect_errors_share_a_base() -> None:
    assert issubclass(EffectTimeoutError, EffectError) and issubclass(EffectTimeoutError, TimeoutError)
    assert issubclass(EffectFailedError, EffectError) and issubclass(EffectError, MzWorkflowsError)
    assert issubclass(UsageError, MzWorkflowsError)


def test_a_value_budget_is_validated_when_declared() -> None:
    with pytest.raises(UsageError, match="value= and value_limit="):
        Budget(value=lambda a: 1)


# --- steps and keyed calls ------------------------------------------------------------


def _stepped(root: Any) -> tuple[App, Any]:
    wf = Workflow("w")

    @wf.step
    async def double(ctx: Ctx, n: int) -> int:
        return 2 * n

    wf.run(root)
    return App([wf], code_version=CODE), double


def test_step_runs_inline_as_a_scope() -> None:
    """A step runs in the case's own run, its reads tagged with its scope, and
    ends as a scope the runtime seals. A sealed step answers from its seal."""
    holder: dict = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(holder["double"], 3)

    ep, holder["double"] = _stepped(root)
    scope = step_scope(holder["double"], (3,))
    assert scope.startswith("step:double:") and len(scope) == len("step:double:") + 16
    key = sealed_key("w", "c1", scope)
    res = invoke(ep, absent=[key])
    assert (res.status, res.output, res.children) == ("done", 6, [])
    assert res.scopes_done == [ScopeDone(scope=scope, output=6, input={"args": [3]})]
    assert [r.scope for r in res.reads if r.key == key] == [scope]
    again = invoke(ep, values={key: {"status": "done", "output": 7, "input": {"args": [3]}}})
    assert (again.output, again.scopes_done) == (7, [])
    assert [w.name for w in ep.manifest().workflows] == ["w"]


def test_voided_step_runs_its_next_generation() -> None:
    holder: dict = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(holder["double"], 3)

    ep, holder["double"] = _stepped(root)
    first, next_ = step_scope(holder["double"], (3,)), step_scope(holder["double"], (3,), generation=1)
    assert next_.startswith("step:double~1:")
    voided = {"status": "voided", "output": 6, "input": {"args": [3]}}
    res = invoke(ep, values={sealed_key("w", "c1", first): voided}, absent=[sealed_key("w", "c1", next_)])
    assert res.output == 6 and [d.scope for d in res.scopes_done] == [next_]


def test_keyed_step_with_new_args_raises() -> None:
    holder: dict = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(holder["double"], 5, key="k")

    ep, holder["double"] = _stepped(root)
    key = sealed_key("w", "c1", "step:double:k")
    old = {"status": "done", "output": 6, "input": {"args": [3]}}
    res = invoke(ep, values={key: old})
    assert res.status == "failed" and _error(res).type == "StepInputChangedError"


def test_calls_and_approvals_in_a_step_are_its_own() -> None:
    """A step's observations and approvals carry its scope in their identity, so
    two steps asking the same thing do not share an answer."""
    wf = Workflow("w")

    @wf.step
    async def check(ctx: Ctx, n: int) -> str:
        await ctx.approval("ok", show={"n": 0})
        return await ctx.observe(ask, "same")

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.all(ctx.step(check, 1), ctx.step(check, 2))

    ep = App([wf], observables=[ask], code_version=CODE)
    scopes = [step_scope(check, (n,)) for n in (1, 2)]
    approvals = [approval_fingerprint("w", "c1", "ok", {"n": 0}, s) for s in scopes]
    res = invoke(ep, absent=[*(sealed_key("w", "c1", s) for s in scopes), *(result_key(fp) for fp in approvals)])
    assert res.status == "pending"
    assert [(a.scope, a.fingerprint) for a in res.approvals] == list(zip(scopes, approvals, strict=True))
    answered = {result_key(fp): {"result": {"outcome": "approved"}, "error": None} for fp in approvals}
    calls = [call_fingerprint("w", "c1", asked("same"), s) for s in scopes]
    res = invoke(
        ep, values=answered, absent=[*(sealed_key("w", "c1", s) for s in scopes), *(result_key(fp) for fp in calls)]
    )
    assert sorted(c.fingerprint for c in res.calls) == sorted(calls) and len(set(calls)) == 2


def test_first_returns_the_earliest_resolved_wait_and_its_seal() -> None:
    """`ctx.first` runs its waits in scope `first:<name>`, returns the earliest in argument order that
    resolved, and ends the scope with its index and value. A sealed one answers from its seal, decoded as its
    wait would return it, without reading the waits."""

    async def root(ctx: Ctx, inp: Any) -> Any:
        i, v = await ctx.first(ctx.approval("ok", show={"n": 1}), ctx.child("kid", "k", output=Ref), name="pick")
        return [i, v.outcome if i == 0 else v.ref]

    ep = build(root)
    scope = "first:pick"
    seal = sealed_key("w", "c1", scope)
    fp = approval_fingerprint("w", "c1", "ok", {"n": 1}, scope)
    child = child_result_key("kid", "k")
    res = invoke(ep, absent=[seal, result_key(fp), child])
    assert res.status == "pending" and set(res.suspended_on) == {result_key(fp), child}
    assert {r.key: r.scope for r in res.reads if r.key in (seal, result_key(fp), child)} == {
        seal: scope,
        result_key(fp): scope,
        child: scope,
    }
    assert [c.scope for c in res.children] == [scope]

    done = {"status": "done", "output": {"ref": "r1"}, "error": None, "input": None}
    res = invoke(ep, values={child: done}, absent=[seal, result_key(fp)])
    assert res.output == [1, "r1"]
    assert res.scopes_done == [ScopeDone(scope=scope, output={"index": 1, "value": {"ref": "r1"}})]

    approved = {"result": {"outcome": "approved"}, "error": None}
    res = invoke(ep, values={child: done, result_key(fp): approved}, absent=[seal])
    assert res.output == [0, "approved"]

    sealed = {"status": "done", "output": {"index": 0, "value": {"outcome": "rejected"}}, "input": None}
    res = invoke(ep, values={seal: sealed})
    assert (res.output, res.scopes_done, keys(res)[-1]) == ([0, "rejected"], [], seal)


def test_first_needs_a_unique_name() -> None:
    async def twice(ctx: Ctx, inp: Any) -> Any:
        await ctx.first(ctx.sleep(timedelta(0), name="a"), name="x")
        return await ctx.first(ctx.sleep(timedelta(0), name="b"), name="x")

    seal = sealed_key("w", "c1", "first:x")
    fired = {after_key("w", "c1", f"first:x/{n}"): {"fired_at": T0} for n in "ab"}
    res = invoke(build(twice), values=fired, absent=[seal], timers={k: T0 for k in fired})
    assert res.status == "failed" and _error(res).type == "UsageError" and "reached twice" in _error(res).message


def test_child_retain_is_declared() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.child("kid", "k", retain=timedelta(hours=1))

    res = invoke(build(root), absent=[child_result_key("kid", "k")])
    assert [(c.workflow, c.case_id, c.retain_ms) for c in res.children] == [("kid", "k", 3_600_000)]


# --- ctx.each ------------------------------------------------------------------------------


def _looping(root: Any) -> App:
    wf = Workflow("w")
    wf.run(root)
    return App([wf], views=[THINGS], code_version=CODE)


def test_each_empty() -> None:
    seen: list = []

    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", [], init=7)
        async for it in loop:
            seen.append(it)
        return loop.state

    res = invoke(_looping(root))
    assert (res.status, res.output, res.children, seen) == ("done", 7, [], [])


def _chain(*items: Any, init: Any = 0) -> str:
    chain = each_seed({"x": 1}, init)
    for item in items:
        chain = each_chain(chain, item)
    return chain


def test_each_runs_iterations_inline_and_resumes_after_the_newest_seal() -> None:
    """Every iteration without a seal runs in the case's run and ends as a scope.
    A later run reads seals from the last item down and starts after the first
    it finds, with the state it holds."""

    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", ["a", "b"], init=0)
        async for it in loop:
            it.state += len(it.item) + it.index
        return loop.state

    ep = _looping(root)
    k0, k1 = sealed_key("w", "c1", "each:turns:0"), sealed_key("w", "c1", "each:turns:1")
    assert miss(ep) == [k1, k0]
    res = invoke(ep, absent=[k0, k1])
    assert (res.status, res.output) == ("done", 3)
    d0, d1 = res.scopes_done
    assert (d0.scope, d0.output, d0.input) == (
        "each:turns:0",
        1,
        {"chain": _chain("a"), "prev": None, "seed": _chain()},
    )
    assert (d1.scope, d1.output, d1.input) == (
        "each:turns:1",
        3,
        {"chain": _chain("a", "b"), "prev": "each:turns:0", "seed": _chain()},
    )
    res = invoke(ep, values={k0: {"status": "done", "output": 5, "input": d0.input}}, absent=[k1])
    assert res.output == 7 and [d.scope for d in res.scopes_done] == ["each:turns:1"]
    res = invoke(ep, values={k1: {"status": "done", "output": 9, "input": d1.input}})
    assert (res.output, res.scopes_done) == (9, []) and k0 not in keys(res)


def test_each_with_changed_items_raises() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", ["a", "c"], init=0)
        async for it in loop:
            it.state += 1
        return loop.state

    sealed = {"status": "done", "output": 2, "input": {"chain": _chain("a", "b"), "prev": "each:turns:0"}}
    res = invoke(_looping(root), values={sealed_key("w", "c1", "each:turns:1"): sealed})
    assert res.status == "failed" and _error(res).type == "StepInputChangedError"


def test_each_tags_reads_with_their_iteration() -> None:
    """What the loop body reads is the iteration's. What code outside the loop
    reads is the body's, so it never counts against an iteration's seal."""

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS).get("outer")
        loop = ctx.each("turns", list(ctx.events("msg")), init=0)
        async for it in loop:
            assert ctx.key == "c1"
            it.state = it.state + _present(ctx.rows(THINGS, fields=("a",)).get(it.item)).a
            ctx.log("turn", n=it.index)
        ctx.log("after the loop")
        return loop.state

    k0, k1 = sealed_key("w", "c1", "each:turns:0"), sealed_key("w", "c1", "each:turns:1")
    values = {
        row_key("s.things", "outer", "a"): 0,
        row_key("s.things", "outer", "b"): 0,
        **_events("msg", ["k1", "k2"]),
        row_key("s.things", "k2", "a"): 4,
        k0: {"status": "done", "output": 3, "input": {"chain": _chain("k1"), "prev": None}},
    }
    res = invoke(_looping(root), values=values, absent=[k1])
    assert (res.status, res.output) == ("done", 7)
    scopes = {r.key: r.scope for r in res.reads}
    assert scopes[row_key("s.things", "k2", "a")] == scopes[k1] == "each:turns:1"
    assert scopes[k0] == "each:turns:0"
    assert scopes[row_key("s.things", "outer", "a")] is None and scopes[event_count_key("w", "c1", "msg")] is None
    assert [e.msg for e in res.logs] == ["turn", "after the loop"]


def test_a_key_read_inside_and_outside_an_iteration_is_the_body_s() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        async for it in ctx.each("turns", ["k1"], init=0):
            it.state = _present(ctx.rows(THINGS, fields=("a",)).get("shared")).a
        return _present(ctx.rows(THINGS, fields=("a",)).get("shared")).a

    shared = row_key("s.things", "shared", "a")
    res = invoke(_looping(root), values={shared: 2}, absent=[sealed_key("w", "c1", "each:turns:0")])
    assert res.output == 2 and {r.key: r.scope for r in res.reads}[shared] is None


def test_each_name_reached_twice_fails() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        for _ in range(2):
            async for _ in ctx.each("turns", [], init=0):
                pass

    assert _error(invoke(_looping(root))).type == "UsageError"


def test_each_over_events_reads_the_newest_checkpoint_and_the_events_tail() -> None:
    """Over `ctx.events`, a run reads the loop's checkpoint, the count, and only the pages that hold the
    events after the newest sealed iteration, never the whole list."""

    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", ctx.events("msg"), init=0)
        async for it in loop:
            it.state += len(it.item) * (it.index + 1)
        return loop.state

    ep = _looping(root)
    cp, count, page0 = (
        checkpoint_key("w", "c1", "each:turns"),
        event_count_key("w", "c1", "msg"),
        event_page_key("w", "c1", "msg", 0),
    )
    assert miss(ep) == [cp]
    assert miss(ep, absent=[cp]) == [count]
    res = invoke(ep, absent=[cp], values=_events("msg", ["a", "bb"]))
    assert (res.status, res.output) == ("done", 5)
    d0, d1 = res.scopes_done
    assert d0.input == {"chain": _chain("a"), "prev": None, "seed": _chain()}
    assert d1.input == {"chain": _chain("a", "bb"), "prev": "each:turns:0", "seed": _chain()}
    assert isinstance(d0.input, dict)
    sealed = {"status": "done", "index": 0, "output": 1, "input": d0.input}
    res = invoke(ep, values={cp: sealed, **_events("msg", ["a", "bb", "ccc"])})
    assert (res.status, res.output) == ("done", 14)
    assert [d.input for d in res.scopes_done] == [
        d1.input,
        {"chain": _chain("a", "bb", "ccc"), "prev": "each:turns:1", "seed": _chain()},
    ]
    scopes = {r.key: r.scope for r in res.reads}
    assert scopes == {input_key("w", "c1"): None, cp: "each:turns:1", count: None, page0: None}
    res = invoke(ep, values={cp: {**sealed, "input": {**d0.input, "seed": "other"}}, **_events("msg", ["a"])})
    assert res.status == "failed" and _error(res).type == "StepInputChangedError"


def test_each_over_events_reads_only_the_pages_after_its_checkpoint() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", ctx.events("msg"), init=0)
        async for it in loop:
            it.state += it.item
        return loop.state

    payloads = list(range(EVENT_PAGE + 8))
    cp = checkpoint_key("w", "c1", "each:turns")
    last = EVENT_PAGE + 3
    sealed = {
        "status": "done",
        "index": last,
        "output": sum(payloads[: last + 1]),
        "input": {"seed": _chain(), "chain": "c"},
    }
    values = {cp: sealed, **_events("msg", payloads)}
    del values[event_page_key("w", "c1", "msg", 0)]
    res = invoke(_looping(root), values=values)
    assert (res.status, res.output) == ("done", sum(payloads))
    assert event_page_key("w", "c1", "msg", 1) in keys(res)
    assert event_page_key("w", "c1", "msg", 0) not in keys(res)


def test_each_over_events_falls_back_to_every_event_when_an_iteration_was_voided() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        loop = ctx.each("turns", ctx.events("msg"), init=0)
        async for it in loop:
            it.state += 1
        return loop.state

    cp = checkpoint_key("w", "c1", "each:turns")
    voided = {"status": "voided", "index": 0, "output": 1, "input": {}}
    values = {cp: voided, **_events("msg", ["a"])}
    assert miss(_looping(root), values=values) == [sealed_key("w", "c1", "each:turns:0")]


def test_events_are_read_when_used() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.events("unused")
        pings = ctx.events("ping")
        return [len(pings), pings == ["p"], list(pings), pings]

    res = invoke(_looping(root), values=_events("ping", ["p"]))
    assert (res.status, res.output) == ("done", [1, True, ["p"], ["p"]])
    assert keys(res) == [input_key("w", "c1"), event_count_key("w", "c1", "ping"), event_page_key("w", "c1", "ping", 0)]


def test_the_length_of_events_reads_the_count_alone() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return [len(ctx.events("ping")), bool(ctx.events("none")), ctx.events("ping")[-1]]

    none = event_count_key("w", "c1", "none")
    res = invoke(_looping(root), values=_events("ping", list(range(EVENT_PAGE + 1))), absent=[none])
    assert res.output == [EVENT_PAGE + 1, False, EVENT_PAGE]
    assert event_page_key("w", "c1", "ping", 0) not in keys(res)


# --- ctx.loop ------------------------------------------------------------------------------


def _paging(stop_at: int) -> App:
    async def root(ctx: Ctx, inp: Any) -> Any:
        pages = ctx.loop("pages", init=0)
        async for it in pages:
            it.state += _present(ctx.rows(THINGS, fields=("a",)).get(f"p{it.index}")).a
            if it.index == stop_at:
                it.stop()
        return pages.state

    return _looping(root)


def _page_rows(n: int) -> dict[str, Any]:
    return {row_key("s.things", f"p{i}", "a"): i + 1 for i in range(n)}


def test_loop_runs_until_stop_and_resumes_after_its_checkpoint() -> None:
    """Every iteration without a seal runs in the case's run and ends as a
    scope. A later run reads the loop's checkpoint, the newest sealed
    iteration, and starts after it with the state it holds. Its read is the
    first iteration's that the run runs, so a seal of that iteration never
    rolls the run back."""
    ep = _paging(2)
    cp = checkpoint_key("w", "c1", "loop:pages")
    assert miss(ep) == [cp]
    res = invoke(ep, absent=[cp], values=_page_rows(3))
    assert (res.status, res.output) == ("done", 6)
    assert [(d.scope, d.output, d.input) for d in res.scopes_done] == [
        ("loop:pages:0", {"state": 1, "stop": False}, {"seed": _chain(), "prev": None}),
        ("loop:pages:1", {"state": 3, "stop": False}, {"seed": _chain(), "prev": "loop:pages:0"}),
        ("loop:pages:2", {"state": 6, "stop": True}, {"seed": _chain(), "prev": "loop:pages:1"}),
    ]
    assert {r.key: r.scope for r in res.reads}[cp] == "loop:pages:0"
    d0 = res.scopes_done[0]
    sealed = {"status": "done", "index": 0, "output": {"state": 10, "stop": False}, "input": d0.input}
    res = invoke(ep, values={cp: sealed, **_page_rows(3)})
    assert (res.output, [d.scope for d in res.scopes_done]) == (15, ["loop:pages:1", "loop:pages:2"])
    scopes = {r.key: r.scope for r in res.reads}
    assert row_key("s.things", "p0", "a") not in scopes and scopes[cp] == "loop:pages:1"


def test_a_stopped_loop_runs_no_iteration() -> None:
    cp = checkpoint_key("w", "c1", "loop:pages")
    stopped = {
        "status": "done",
        "index": 4,
        "output": {"state": 9, "stop": True},
        "input": {"seed": _chain(), "prev": "loop:pages:3"},
    }
    res = invoke(_paging(2), values={cp: stopped})
    assert (res.status, res.output, res.scopes_done) == ("done", 9, [])
    assert {r.key: r.scope for r in res.reads}[cp] is None


def test_loop_with_changed_input_raises() -> None:
    cp = checkpoint_key("w", "c1", "loop:pages")
    sealed = {
        "status": "done",
        "index": 0,
        "output": {"state": 1, "stop": False},
        "input": {"seed": "other", "prev": None},
    }
    res = invoke(_paging(2), values={cp: sealed, **_page_rows(3)})
    assert res.status == "failed" and _error(res).type == "StepInputChangedError"


def test_a_voided_loop_runs_afresh_under_its_next_generation() -> None:
    cp0, cp1 = checkpoint_key("w", "c1", "loop:pages"), checkpoint_key("w", "c1", "loop:pages~1")
    voided = {
        "status": "voided",
        "index": 1,
        "output": {"state": 3, "stop": False},
        "input": {"seed": _chain(), "prev": "loop:pages:0"},
    }
    res = invoke(_paging(0), values={cp0: voided, **_page_rows(1)}, absent=[cp1])
    assert (res.status, res.output, [d.scope for d in res.scopes_done]) == ("done", 1, ["loop:pages~1:0"])


def test_each_iteration_rejects_stop_and_loop_names_are_unique() -> None:
    async def stops(ctx: Ctx, inp: Any) -> Any:
        async for it in ctx.each("turns", ["a"], init=0):
            it.stop()

    async def twice(ctx: Ctx, inp: Any) -> Any:
        for _ in range(2):
            async for it in ctx.loop("pages", init=0):
                it.stop()

    k0 = sealed_key("w", "c1", "each:turns:0")
    assert _error(invoke(_looping(stops), absent=[k0])).type == "UsageError"
    res = invoke(_looping(twice), absent=[checkpoint_key("w", "c1", "loop:pages")])
    assert _error(res).type == "UsageError"


# --- end, until, signal and timeouts -----------------------------------------


def test_returning_keeps_the_case_live_and_end_finishes_it() -> None:
    async def returns(ctx: Ctx, inp: Any) -> Any:
        return "decided"

    async def ends(ctx: Ctx, inp: Any) -> Any:
        return ctx.end("decided")

    live = invoke(build(returns))
    assert (live.status, live.output, live.finished) == ("done", "decided", False)
    ended = invoke(build(ends))
    assert (ended.status, ended.output, ended.finished) == ("done", "decided", True)


def test_until_returns_the_row_or_none_at_the_deadline() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        row = await ctx.rows(THINGS).until("k1", lambda r: r.a > 5, timeout=timedelta(hours=1))
        return None if row is None else row.a

    ep = build(root)
    a, b = row_key("s.things", "k1", "a"), row_key("s.things", "k1", "b")
    k = after_key("w", "c1", "until:s.things:k1")
    waiting = invoke(ep, values={a: 1, b: 0}, absent=[k])
    assert waiting.status == "pending" and waiting.reads[-1].fire_at == T0 + 3_600_000
    assert invoke(ep, values={a: 7, b: 0}).output == 7  # The deadline is not read once the predicate holds.
    assert invoke(ep, values={a: 1, b: 0, k: {"fired_at": T0}}).status == "done"
    assert invoke(ep, absent=[a, b, k]).status == "pending"


def test_until_without_a_predicate_waits_for_the_row_to_exist() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        row = await ctx.rows(THINGS).until("k1", timeout=timedelta(hours=1))
        return "missing" if row is None else row.a

    ep = build(root)
    a, b = row_key("s.things", "k1", "a"), row_key("s.things", "k1", "b")
    k = after_key("w", "c1", "until:s.things:k1")
    assert invoke(ep, absent=[a, b, k]).status == "pending"
    assert invoke(ep, values={a: 0, b: 0}).output == 0  # Any row satisfies the wait, even a falsy one.
    assert invoke(ep, absent=[a, b], values={k: {"fired_at": T0}}).output == "missing"


def test_until_reads_and_waits_on_only_the_bound_fields() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        row = await ctx.rows(THINGS, fields=("a",)).until("k1", lambda r: r.a > 5)
        return row.a

    ep = build(root)
    a, b = row_key("s.things", "k1", "a"), row_key("s.things", "k1", "b")
    waiting = invoke(ep, values={a: 1})
    assert waiting.status == "pending" and waiting.suspended_on == [a] and b not in keys(waiting)
    assert invoke(ep, values={a: 7}).output == 7


def test_signal_returns_the_first_payload_or_times_out() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.signal("go", timeout=timedelta(hours=1))

    ep = build(root)
    race = race_key("w", "c1", "signal:go")
    pending = invoke(ep, absent=[race])
    assert pending.status == "pending" and pending.reads[-1].ref == event_page_key("w", "c1", "go", 0)
    assert invoke(ep, values={race: ["a", "b"]}).output == "a"
    assert _error(invoke(ep, values={race: {"timed_out": True}})).type == "SignalTimeoutError"

    async def untimed(ctx: Ctx, inp: Any) -> Any:
        return await ctx.signal("go")

    k = event_page_key("w", "c1", "go", 0)
    assert invoke(build(untimed), absent=[k]).status == "pending"
    assert invoke(build(untimed), values={k: [3]}).output == 3


def test_observe_timeout_races_its_answer() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.observe(look, "abc", timeout=timedelta(minutes=5))

    ep = build(root)
    req = ObserveCall(kind="observe", observable="t.look", version="3", args=["abc"])
    fp = call_fingerprint("w", "c1", req)
    race = race_key("w", "c1", f"call:{fp}")
    pending = invoke(ep, absent=[race])
    assert pending.status == "pending" and [c.fingerprint for c in pending.calls] == [fp]
    assert pending.reads[-1].ref == result_key(fp)
    assert invoke(ep, values={race: {"result": 3, "error": None}}).output == 3
    assert _error(invoke(ep, values={race: {"timed_out": True}})).type == "ObservableTimeoutError"


def test_iteration_waiting_outside_the_loop_records_what_it_read() -> None:
    """A run that waits before it reaches its loop records what it read, as the
    body's, so the key appearing runs it again."""

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS)["gate"]
        loop = ctx.each("turns", ["k1"], init=0)
        async for it in loop:
            it.state = 1
        return loop.state

    ep = _looping(root)
    a, b = row_key("s.things", "gate", "a"), row_key("s.things", "gate", "b")
    res = invoke(ep, absent=[a, b])
    assert res.status == "pending" and {r.key: r.scope for r in res.reads if r.key in (a, b)} == {a: None, b: None}
    assert invoke(ep, values={a: 1, b: 1}, absent=[sealed_key("w", "c1", "each:turns:0")]).output == 1


def test_each_and_end_inside_a_step_fail() -> None:
    wf = Workflow("w")

    @wf.step
    async def loops(ctx: Ctx, n: int) -> int:
        async for _ in ctx.each("inner", [1], init=0):
            pass
        return n

    @wf.step
    async def keeps(ctx: Ctx, n: int) -> Any:
        return ctx.end(n)

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.step(loops if inp["x"] == 1 else keeps, 1)

    ep = App([wf], code_version=CODE)
    assert _error(invoke(ep, absent=[sealed_key("w", "c1", step_scope(loops, (1,)))])).type == "UsageError"
    res = invoke(ep, values={input_key("w", "c1"): {"x": 2}}, absent=[sealed_key("w", "c1", step_scope(keeps, (1,)))])
    assert _error(res).type == "UsageError"


# --- undo --------------------------------------------------------------------------


@action("act.cancel", key=("id",))
async def cancel(args: Args, idempotency_key: str) -> None: ...


@action("act.book", key=("id",), undo=cancel, undo_args=lambda a, ref: Args(id=a.id, n=ref["n"]))
async def book(args: Args, idempotency_key: str) -> dict:
    raise NotImplementedError


def test_undo_declares_one_undo_at_a_time_newest_first() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.undo()
        return "undone"

    wf = Workflow("w")
    wf.run(root)
    ep = App([wf], actions=[book, cancel], code_version=CODE)
    k = "undoable:w/c1"
    assert invoke(ep, absent=[k]).output == "undone"
    entries = [
        {"effect_id": "a" * 32, "action": "act.book", "args": {"id": "b", "n": 1}, "result": {"n": 7}},
        {"effect_id": "b" * 32, "action": "act.book", "args": {"id": "a", "n": 1}, "result": {"n": 8}},
    ]
    args = {"id": "b", "n": 7}
    eid = effect_id("act.cancel", effect_key(["id"], args, "a" * 32), args)
    listed = {"open": [], "undoable": entries}
    first = invoke(ep, values={k: listed}, absent=[outcome_key(eid)])
    assert first.status == "pending"
    assert [(e.args, e.compensates, e.effect_id) for e in first.effects] == [(args, "a" * 32, eid)]
    failed = invoke(ep, values={k: listed, outcome_key(eid): outcome("failed", error="no")})
    assert _error(failed).type == "EffectFailedError"


def test_undo_waits_for_what_the_case_has_in_flight() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        await ctx.undo()
        return "undone"

    wf = Workflow("w")
    wf.run(root)
    ep = App([wf], actions=[book, cancel], code_version=CODE)
    k = "undoable:w/c1"
    x = "c" * 32

    def with_open(state: str, scopes: list[str] | None = None) -> dict:
        return {"open": [{"effect_id": x, "state": state, "scopes": scopes or []}], "undoable": []}

    flying = invoke(ep, values={k: with_open("in_flight")}, absent=[outcome_key(x)])
    assert flying.status == "pending" and set(flying.suspended_on) == {k, outcome_key(x)}
    unknown = invoke(ep, values={k: with_open("unknown")})
    assert unknown.status == "pending" and unknown.suspended_on == [k]  # Until an operator decides.
    # Unsent and named only by an earlier run: held, so the gate never sends it. Not waited for.
    assert invoke(ep, values={k: with_open("unsent")}).output == "undone"

    # Unsent and declared in a step this round reached: waited for, since the run stands on it.
    stepped = Workflow("w")

    @stepped.step
    async def reserve(ctx: Ctx, n: int) -> int:
        return n

    @stepped.run
    async def saga(ctx: Ctx, inp: Any) -> Any:
        await ctx.step(reserve, 1)
        await ctx.undo()
        return "undone"

    scope = step_scope(reserve, (1,))
    seal = {sealed_key("w", "c1", scope): {"status": "done", "output": 1, "input": {"args": [1]}}}
    ep2 = App([stepped], actions=[book, cancel], code_version=CODE)
    waits = invoke(ep2, values={**seal, k: with_open("unsent", [scope])}, absent=[outcome_key(x)])
    assert waits.status == "pending" and outcome_key(x) in waits.suspended_on
    assert invoke(ep2, values={**seal, k: with_open("unsent", ["step:other"])}).output == "undone"


def test_undo_must_be_served() -> None:
    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    with pytest.raises(UsageError, match="not served"):
        App([wf], actions=[book], code_version=CODE)
    with pytest.raises(UsageError, match="undo_args= needs undo="):
        action("act.x", key=("id",), undo_args=lambda a, r: a)(do._fn)


# --- update ------------------------------------------------------------------------


class Handle(BaseModel):
    ref: str


class Addressed(BaseModel):
    id: str
    n: int
    ref: str


seen: list[Addressed] = []


@action("act.drop", key=("id",))
async def drop(args: Args, idempotency_key: str) -> None: ...


@action("act.rewrite", key=("id",))
async def rewrite(args: Addressed, idempotency_key: str) -> Handle:
    seen.append(args)
    return Handle(ref=args.ref)


@action(
    "act.place",
    key=("id",),
    undo=drop,
    update=rewrite,
    update_args=lambda a, h: Addressed(id=a.id, n=a.n, ref=h.ref),
)
async def place(args: Args, idempotency_key: str) -> Handle:
    raise NotImplementedError


def act(ep: App, name: str, args: dict, replaces: Replaced | None = None) -> Ok | ActFailure:
    eid = effect_id(name, effect_key(["id"], args), args)
    req = ActRequest(
        workflow="w",
        action=name,
        effect_id=eid,
        idempotency_key=eid,
        args=args,
        attempt=1,
        replaces=replaces,
    )
    return asyncio.run(run_act(ep, req))


def test_an_update_runs_with_update_args_of_the_prior_result() -> None:
    seen.clear()
    ep = App([], actions=[place, rewrite, drop], code_version=CODE)
    prior = Replaced(action="act.place", effect_id="a" * 32, result={"ref": "R-1"})
    out = act(ep, "act.rewrite", {"id": "k1", "n": 2}, prior)
    assert isinstance(out, Ok) and out.result == {"ref": "R-1"}
    assert seen == [Addressed(id="k1", n=2, ref="R-1")]


def test_an_update_that_cannot_be_built_is_permanent_and_never_runs() -> None:
    seen.clear()
    ep = App([], actions=[place, rewrite, drop], code_version=CODE)
    no_handle = Replaced(action="act.place", effect_id="a" * 32, result=None)
    out = act(ep, "act.rewrite", {"id": "k1", "n": 2}, no_handle)
    assert isinstance(out, ActFailure) and out.error_class == "permanent"
    other = Replaced(action="act.rewrite", effect_id="a" * 32, result={"ref": "R-1"})
    out = act(ep, "act.rewrite", {"id": "k1", "n": 2}, other)
    assert isinstance(out, ActFailure) and out.error_class == "permanent" and "not the update" in out.error.message
    assert seen == []


def test_update_declarations_are_checked() -> None:
    with pytest.raises(UsageError, match="update_args= needs update="):
        action("act.x", key=("id",), undo=drop, update_args=lambda a, r: a)(do._fn)

    @action("act.retype", key=("id",))
    async def retype(args: Args, idempotency_key: str) -> int:
        return 0

    @action("act.typed", key=("id",), undo=drop, update=retype)
    async def typed(args: Args, idempotency_key: str) -> Handle:
        raise NotImplementedError

    with pytest.raises(UsageError, match="return another type"):
        App([], actions=[typed, retype, drop], code_version=CODE)


# --- changes= lint -----------------------------------------------------------------


class Payment(BaseModel):
    refunded_cents: int


PAYMENTS = view("s.payments", key="order_id", row=Payment)


class RefundArgs(BaseModel):
    order_id: str
    cents: int


@action("act.refund", key=("order_id",), changes=[Changes(PAYMENTS, "order_id", "refunded_cents")])
async def refund_changes(args: RefundArgs, idempotency_key: str) -> None: ...


def test_changes_lint() -> None:
    wf = Workflow("w")

    @wf.step
    async def decide(ctx: Ctx, order: str) -> int:
        ctx.commit(refund_changes, RefundArgs(order_id=order, cents=300))
        return ctx.rows(PAYMENTS)[order].refunded_cents

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        if inp["in_step"]:
            return await ctx.step(decide, "o1")
        if ctx.rows(PAYMENTS)[inp["order"]].refunded_cents == 0:
            ctx.commit(refund_changes, RefundArgs(order_id="o1", cents=300))
        return "ok"

    ep = App([wf], actions=[refund_changes], views=[PAYMENTS], code_version=CODE)
    paid = row_key("s.payments", "o1", "refunded_cents")
    res = invoke(ep, values={input_key("w", "c1"): {"in_step": False, "order": "o1"}, paid: 0})
    assert (
        res.status == "failed"
        and _error(res).message == "reads refunded_cents that act.refund changes: decide inside a step"
    )
    other = invoke(
        ep,
        values={
            input_key("w", "c1"): {"in_step": False, "order": "o2"},
            row_key("s.payments", "o2", "refunded_cents"): 0,
        },
    )
    assert other.status == "done"  # Another row: no lint.

    inside = invoke(
        ep,
        values={input_key("w", "c1"): {"in_step": True}, paid: 0},
        absent=[sealed_key("w", "c1", step_scope(decide, ["o1"]))],
    )
    assert inside.status == "done"  # The same read inside a step passes.


# --- default-free identity ---------------------------------------------------------------


class Address(BaseModel):
    city: str
    unit: str = ""


class ShipV1(BaseModel):
    order_id: str
    to: Address


class ShipV2(BaseModel):
    order_id: str
    to: Address
    note: str = ""
    express: bool = False


@action("act.recall", key=("order_id",))
async def recall(a: Any, idempotency_key: str) -> None: ...


@action("act.ship", key=("order_id",), undo=recall)
async def ship_v1(a: ShipV1, idempotency_key: str) -> None: ...


@action("act.ship", key=("order_id",), undo=recall)
async def ship_v2(a: ShipV2, idempotency_key: str) -> None: ...


@action("act.ship", key=("order_id", "express"), undo=recall)
async def ship_express(a: ShipV2, idempotency_key: str) -> None: ...


def _ship_effect(ship: Any, args: BaseModel) -> Any:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(ship, args)
        return "ok"

    wf = Workflow("w")
    wf.run(root)
    res = invoke(App([wf], actions=[ship, recall], code_version=CODE))
    assert res.status == "done", res.error
    return res.effects[0]


def test_identity_ignores_defaults() -> None:
    """Adding a field with a default to an args model, at any depth, leaves the
    effect ID of args that do not set it unchanged. A field set to a value other
    than its default is part of the identity."""
    v1 = _ship_effect(ship_v1, ShipV1(order_id="o1", to=Address(city="Oslo")))
    v2 = _ship_effect(ship_v2, ShipV2(order_id="o1", to=Address(city="Oslo")))
    assert v2.effect_id == v1.effect_id and v2.args == {"order_id": "o1", "to": {"city": "Oslo"}}
    noted = _ship_effect(ship_v2, ShipV2(order_id="o1", to=Address(city="Oslo"), note="fragile"))
    assert noted.effect_id != v1.effect_id and noted.args["note"] == "fragile"


def test_key_fields_are_kept_at_their_default() -> None:
    """An action's key fields stay in its args even when they equal their
    default, since the key is computed from them."""
    eff = _ship_effect(ship_express, ShipV2(order_id="o1", to=Address(city="Oslo")))
    assert eff.args == {"order_id": "o1", "to": {"city": "Oslo"}, "express": False}


def test_step_identity_ignores_defaults() -> None:
    """A step's scope hashes its args the same way."""
    wf = Workflow("w")

    @wf.step
    async def ship(ctx: Ctx, s: Any) -> str:
        return "ok"

    assert step_scope(ship, [ShipV1(order_id="o1", to=Address(city="Oslo"))]) == step_scope(
        ship, [ShipV2(order_id="o1", to=Address(city="Oslo"))]
    )


def test_all_learns_unknown_keys_before_waiting_or_reporting_errors() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.all(ctx.observe(ask, "fails"), ctx.observe(ask, "waits"), ctx.observe(ask, "unknown"))

    ep = build(root)
    failed, waiting, unknown = miss(ep)
    values = {failed: {"error": "observable failed", "result": None}}
    assert miss(ep, values=values, absent=[waiting]) == [unknown]

    res = invoke(ep, values=values, absent=[waiting, unknown])
    assert res.status == "pending"
    assert res.suspended_on == [waiting, unknown]

    values.update({waiting: {"result": "ready"}, unknown: {"result": "ready"}})
    res = invoke(ep, values=values)
    assert res.status == "failed" and _error(res).type == "ObservableError"
    assert res.calls == []


def test_first_learns_an_earlier_unknown_wait_before_accepting_a_later_answer() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        return await ctx.first(ctx.observe(ask, "earlier"), ctx.observe(ask, "later"), name="pick")

    ep = build(root)
    seal = sealed_key("w", "c1", "first:pick")
    earlier, later = miss(ep, absent=[seal])
    assert miss(ep, values={later: {"result": "later"}}, absent=[seal]) == [earlier]

    res = invoke(ep, values={later: {"result": "later"}}, absent=[seal, earlier])
    assert res.status == "done" and res.output == [1, "later"]


# --- budgets ------------------------------------------------------------------------------


class Payout(BaseModel):
    order_id: str
    customer_id: str
    cents: int


@action("act.claw_back", key=("order_id",))
async def claw_back(a: Payout, idempotency_key: str) -> None: ...


@action(
    "act.payout",
    key=("order_id",),
    undo=claw_back,
    budget=[
        Budget(rate=Rate(10, per=timedelta(minutes=1)), name="global"),
        Budget(per=("customer_id",), value=lambda p: p.cents, value_limit=500, on_exceed="fail", name="customer"),
    ],
)
async def payout(a: Payout, idempotency_key: str) -> None: ...


def _payout_effect(args: Payout) -> Any:
    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(payout, args)
        return "ok"

    wf = Workflow("w")
    wf.run(root)
    res = invoke(App([wf], actions=[payout, claw_back], code_version=CODE))
    assert res.status == "done", res.error
    return res.effects[0]


def test_an_effect_carries_what_it_spends_against_each_budget() -> None:
    effect = _payout_effect(Payout(order_id="o1", customer_id="c7", cents=120))
    spend = {s.budget: (s.part, s.value) for s in effect.spend}
    assert spend == {"global": ("[]", None), "customer": ('["c7"]', 120.0)}


def test_a_budget_refusal_raises_budget_exceeded() -> None:
    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            await ctx.maintain(payout, Payout(order_id="o1", customer_id="c7", cents=900))
        except BudgetExceededError as e:
            return {"budget": e.budget, "failed": isinstance(e, EffectFailedError)}

    wf = Workflow("w")
    wf.run(root)
    ep = App([wf], actions=[payout, claw_back], code_version=CODE)
    eid = _payout_effect(Payout(order_id="o1", customer_id="c7", cents=900)).effect_id
    res = invoke(ep, values={outcome_key(eid): outcome("failed", error="budget exceeded: customer")})
    assert res.status == "done" and res.output == {"budget": "customer", "failed": True}


def _report(o: Any) -> Any:
    if o is None:
        return None
    return [o.state, o.result, type(o.error).__name__ if o.error else None, o.reissuable, o.stored_failure]


def test_outcome_declares_nothing_and_reads_without_waiting() -> None:
    args = {"id": "b", "n": 1}
    e0 = effect_id("act.book", effect_key(["id"], args), args, 0)

    async def root(ctx: Ctx, inp: Any) -> Any:
        return _report(ctx.outcome(book, args))

    ep = _with_book(root)
    res = invoke(ep)
    assert (res.status, res.output, res.effects) == ("done", None, [])
    res = invoke(ep, values={outcome_key(e0): outcome("failed", error="no rooms")})
    assert res.output == ["failed", None, "EffectFailedError", True, True] and res.effects == []
    res = invoke(ep, values={outcome_key(e0): outcome("confirmed", {"n": 1})})
    assert res.output == ["confirmed", {"n": 1}, None, False, False]
    res = invoke(ep, values={outcome_key(e0): outcome("superseded")})
    assert res.output == ["superseded", None, "EffectSupersededError", False, False]


def test_outcome_and_maintain_name_one_effect_after_a_reissue_and_an_engine_undo() -> None:
    first, other = {"id": "b", "n": 1}, {"id": "b", "n": 2}
    key = effect_key(["id"], first)
    e0 = effect_id("act.book", key, first, 0)
    e1, e2 = (effect_id("act.book", key, other, i) for i in (1, 2))

    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            await ctx.maintain(book, first)
        except EffectFailedError as e:
            read = ctx.outcome(book, other, reissue=e)
            h = ctx.maintain(book, other, reissue=e)
            return [h.effect_id, h.issue, _report(read)]
        return "booked"

    ep = _with_book(root)
    failed = {outcome_key(e0): outcome("failed", error="no rooms")}
    res = invoke(ep, values=failed)
    assert res.output == [e1, 1, None]
    assert [(e.effect_id, e.reissue_of) for e in res.effects] == [(e1, e0)]  # The reissue replaces e0.

    # Issue 1 was undone by the engine: the declaration and the read both move on to issue 2.
    undone = {
        **failed,
        outcome_key(e1): {**outcome("compensated", {"n": 2}), "auto": True},
        released_key(e1): {"by": "undo"},
    }
    res = invoke(ep, values=undone)
    assert res.output == [e2, 2, None]
    assert [(e.effect_id, e.issue, e.reissue_of) for e in res.effects] == [(e2, 2, e0)]


def test_reissue_refuses_superseded_unknown_abandoned_and_other_keys() -> None:
    args = {"id": "b", "n": 1}
    key = effect_key(["id"], args)
    errors = [
        EffectSupersededError("e" * 32, "superseded"),
        EffectUnknownError("e" * 32, "unknown"),
        EffectAbandonedError("e" * 32, "unknown"),
        EffectFailedError("e" * 32, "failed", action="act.book", key=effect_key(["id"], {"id": "other"})),
    ]
    for error in errors:

        async def root(ctx: Ctx, inp: Any, error: Any = error) -> Any:
            ctx.maintain(book, args, reissue=error)

        assert _error(invoke(_with_book(root))).type == "UsageError"

        async def read(ctx: Ctx, inp: Any, error: Any = error) -> Any:
            ctx.outcome(book, args, reissue=error)

        assert _error(invoke(_with_book(read))).type == "UsageError"

    undone = EffectUndoneError("e" * 32, "compensated", action="act.book", key=key)

    async def commit(ctx: Ctx, inp: Any) -> Any:
        ctx.commit(book, args, reissue=undone)

    assert "failed effect only" in _error(invoke(_with_book(commit))).message


def test_a_failed_commit_is_reissued_with_other_args() -> None:
    args, other = {"id": "k1", "n": 1}, {"id": "k1", "n": 2}
    key = effect_key(["id"], args)
    c0, c1 = (row_commit_id("act.do", key, "w", "c1", i) for i in (0, 1))

    async def root(ctx: Ctx, inp: Any) -> Any:
        sent = ctx.outcome(do, args, once_per="row")
        if sent is not None and sent.stored_failure:
            return ctx.commit(do, other, reissue=sent.error).effect_id
        return ctx.commit(do, args).effect_id

    ep = build(root)
    assert invoke(ep).output == c0
    res = invoke(ep, values={outcome_key(c0): outcome("failed", error="refused")})
    assert res.output == c1 and [(e.effect_id, e.issue, e.reissue_of) for e in res.effects] == [(c1, 1, c0)]


def test_a_declaration_follows_the_decision_on_an_unknown_effect_unawaited() -> None:
    args = {"id": "b", "n": 1}
    key = effect_key(["id"], args)
    e0, e1 = (effect_id("act.book", key, args, i) for i in (0, 1))
    d = decision_key(e0)

    async def root(ctx: Ctx, inp: Any) -> Any:
        h = ctx.maintain(book, args)
        return [h.effect_id, _report(ctx.outcome(book, args)), _report(h.outcome)]

    ep = _with_book(root)
    unknown = {outcome_key(e0): outcome("unknown", error="timeout")}
    res = invoke(ep, values=unknown, absent=[d])
    assert res.status == "done" and res.output == [e0, None, None]  # Undecided: nothing waits.
    res = invoke(ep, values={**unknown, d: {"choice": "done", "result": {"n": 7}, "decided_by": "ann"}})
    taken = ["unknown", {"n": 7}, None, False, False]
    assert res.output == [e0, taken, taken]
    res = invoke(ep, values={**unknown, d: {"choice": "abandon", "decided_by": "ann"}})
    assert isinstance(res.output, list) and res.output[1] == ["unknown", None, "EffectAbandonedError", False, True]
    reissued = {**unknown, d: {"choice": "reissue", "decided_by": "ann"}, released_key(e0): {"by": "decision"}}
    res = invoke(ep, values=reissued)
    assert res.output == [e1, None, None]
    assert [(e.effect_id, e.issue, e.reissue_of) for e in res.effects] == [(e1, 1, e0)]


# --- peek ---------------------------------------------------------------------------------


def test_peek_returns_the_row_and_is_no_premise() -> None:
    a = row_key("s.things", "k1", "a")
    b = row_key("s.things", "k1", "b")

    async def root(ctx: Ctx, inp: Any) -> Any:
        row = ctx.rows(THINGS).peek("k1")
        return None if row is None else row.a

    ep = build(root)
    assert set(miss(ep)) == {a, b}  # A peek of a missing key asks for it.
    res = invoke(ep, values={a: 7, b: None})
    assert res.output == 7
    assert {r.key: r.premise for r in res.reads if r.key.startswith("row:")} == {a: False, b: False}
    assert invoke(ep, absent=[a, b]).output is None


def test_a_key_read_and_peeked_is_a_premise() -> None:
    a = row_key("s.things", "k1", "a")

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.rows(THINGS, fields=("a",)).peek("k1")
        return _present(ctx.rows(THINGS, fields=("a",)).get("k1")).a

    res = invoke(build(root), values={a: 3})
    assert [(r.key, r.premise) for r in res.reads if r.key == a] == [(a, True)]


def test_a_held_peek_returns_the_value_the_continued_run_saw_in_its_scope() -> None:
    a = row_key("s.things", "k1", "a")
    b = row_key("s.things", "k1", "b")

    async def root(ctx: Ctx, inp: Any) -> Any:
        row = ctx.rows(THINGS).peek("k1")
        return None if row is None else row.a

    ep = build(root)
    now = {a: 9, b: None}
    held = [Held(key=a, value=7), Held(key=b, absent=True)]
    res = invoke(ep, values=now, held=held)
    assert res.output == 7  # The held value, not the snapshot's 9.
    assert [(r.key, r.scope, r.premise) for r in res.reads if r.key == a] == [(a, None, False)]
    elsewhere = [Held(key=a, scope="step:other:x", value=7), Held(key=b, scope="step:other:x", absent=True)]
    assert invoke(ep, values=now, held=elsewhere).output == 9  # Held in another scope: read now.
    assert invoke(ep, held=held).output == 7  # A held key needs no snapshot value.


def test_a_key_read_after_a_held_peek_of_it_is_read_now() -> None:
    a = row_key("s.things", "k1", "a")

    async def root(ctx: Ctx, inp: Any) -> Any:
        peeked = _present(ctx.rows(THINGS, fields=("a",)).peek("k1")).a
        read = _present(ctx.rows(THINGS, fields=("a",)).get("k1")).a
        return [peeked, read]

    res = invoke(build(root), values={a: 9}, held=[Held(key=a, value=7)])
    assert res.output == [9, 9]  # The read makes the key a premise, so the body runs again without holding it.
    assert [(r.key, r.premise) for r in res.reads if r.key == a] == [(a, True)]
    same = invoke(build(root), values={a: 7}, held=[Held(key=a, value=7)])
    assert same.output == [7, 7]


def test_a_maintained_declaration_reads_released_and_no_outcome() -> None:
    args = {"id": "b", "n": 1}
    key = effect_key(["id"], args)
    e0, e1 = (effect_id("act.book", key, args, i) for i in (0, 1))

    async def root(ctx: Ctx, inp: Any) -> Any:
        return ctx.maintain(book, args).effect_id

    ep = _with_book(root)
    res = invoke(ep)
    assert res.output == e0 and released_key(e0) in keys(res)
    assert not [k for k in keys(res) if k.startswith("outcome:")]
    undone = invoke(ep, values={released_key(e0): {"by": "undo"}})
    assert undone.output == e1  # The engine undid issue 0: the declaration names issue 1.


def test_a_commit_reads_the_outcome_of_the_maintained_effect_it_would_convert() -> None:
    args = {"id": "b", "n": 1}
    key = effect_key(["id"], args)
    maintained = effect_id("act.book", key, args)

    async def root(ctx: Ctx, inp: Any) -> Any:
        return ctx.commit(book, args).effect_id

    ep = _with_book(root)
    assert outcome_key(maintained) in miss(ep, outcomes=False)
    converted = invoke(ep, values={outcome_key(maintained): outcome("confirmed", {"n": 1})})
    assert converted.output == maintained and outcome_key(maintained) in keys(converted)
    fresh = invoke(ep)
    assert fresh.output == row_commit_id("act.book", key, "w", "c1")


def test_a_peek_of_a_field_an_action_changes_passes_the_lint() -> None:
    wf = Workflow("w")

    @wf.run
    async def root(ctx: Ctx, inp: Any) -> Any:
        paid = ctx.rows(PAYMENTS).peek("o1")
        ctx.commit(refund_changes, RefundArgs(order_id="o1", cents=300 + (paid.refunded_cents if paid else 0)))
        return "ok"

    ep = App([wf], actions=[refund_changes], views=[PAYMENTS], code_version=CODE)
    res = invoke(ep, values={row_key("s.payments", "o1", "refunded_cents"): 0})
    assert res.status == "done"


def test_commit_names_its_obligation_by_once_per() -> None:
    args = {"id": "k1", "n": 1}
    key = effect_key(["id"], args)
    seen: dict[str, Any] = {}

    async def root(ctx: Ctx, inp: Any) -> Any:
        for scope in ("row", "case", "key"):
            h = ctx.commit(do, args, once_per=scope)
            seen[scope] = h.effect_id
            ctx._round.effects.clear()  # One commit per scope, each judged alone.
        return "ok"

    invoke(build(root))
    assert seen == {
        "row": commit_effect_id(obligation_id("act.do", key, {"workflow": "w", "row": "c1"})),
        "case": commit_effect_id(obligation_id("act.do", key, {"workflow": "w", "case": "c1"})),
        "key": commit_effect_id(obligation_id("act.do", key, None)),
    }


def test_commit_declares_the_effect_recorded_for_its_obligation() -> None:
    """A recorded effect for the issue is declared with the args it was sent with, the args asked for kept
    apart: nothing is sent for them. A recorded effect under another ID, such as a converted maintained
    effect, is declared under that ID and its own issue."""
    args, sent = {"id": "k1", "n": 2}, {"id": "k1", "n": 1}
    key = effect_key(["id"], args)
    obl = obligation_id("act.do", key, {"workflow": "w", "row": "c1"})
    other = effect_id("act.do", key, sent, 3)

    async def root(ctx: Ctx, inp: Any) -> Any:
        h = ctx.commit(do, args)
        return [h.effect_id, h.issue]

    entry = {"issue": 0, "effect_id": other, "args": sent, "effect_issue": 3}
    res = invoke(build(root), values={obligation_key(obl): [entry]})
    assert res.output == [other, 0]
    (e,) = res.effects
    assert (e.effect_id, e.args, e.asked, e.issue, e.obligation) == (other, sent, args, 3, obl)

    own = commit_effect_id(obl)
    res = invoke(build(root), values={obligation_key(obl): [{**entry, "effect_id": own, "effect_issue": 0}]})
    (e,) = res.effects
    assert (e.effect_id, e.args, e.asked) == (own, sent, args)
    res = invoke(
        build(root), values={obligation_key(obl): [{**entry, "effect_id": own, "args": args, "effect_issue": 0}]}
    )
    assert res.effects[0].asked is None


def test_a_failed_commit_and_its_reissue_follow_one_chain_of_the_obligation() -> None:
    """The plain commit reads issue 0 as failed, the reissue names issue 1, which the obligation records,
    and a later run of the same body follows the same chain."""
    args = {"id": "k1", "n": 1}
    key = effect_key(["id"], args)
    obl = obligation_id("act.do", key, {"workflow": "w", "row": "c1"})
    c0, c1 = commit_effect_id(obl, 0), commit_effect_id(obl, 1)

    async def root(ctx: Ctx, inp: Any) -> Any:
        sent = ctx.outcome(do, args, once_per="row")
        if sent is not None and sent.reissuable:
            return ctx.commit(do, args, reissue=sent.error).effect_id
        return ctx.commit(do, args).effect_id

    entries = [
        {"issue": 0, "effect_id": c0, "args": args, "effect_issue": 0},
        {"issue": 1, "effect_id": c1, "args": args, "effect_issue": 1},
    ]
    values = {obligation_key(obl): entries, outcome_key(c0): outcome("failed", error="refused")}
    assert invoke(build(root), values=values).output == c1


# --- ending -----------------------------------------------------------------------------------


def test_ending_while_maintaining_fails_and_a_commit_keeps_it() -> None:
    args = {"id": "b", "n": 1}
    key = effect_key(["id"], args)
    maintained = effect_id("act.book", key, args)
    mode: list[str] = ["bare"]

    async def root(ctx: Ctx, inp: Any) -> Any:
        ctx.maintain(book, args)
        if mode[0] == "commit":
            ctx.commit(book, args)
        return ctx.end("done")

    ep = _with_book(root)
    bare = invoke(ep)
    assert bare.status == "failed" and "ending keeps nothing by itself" in _error(bare).message
    mode[0] = "commit"
    kept = invoke(ep)
    assert kept.status == "done" and kept.finished
    assert [(e.effect_id, e.mode) for e in kept.effects] == [(maintained, "commit")]  # Converted, one effect.


def test_ending_after_a_maintained_effect_failed_is_allowed() -> None:
    args = {"id": "b", "n": 1}
    e0 = effect_id("act.book", effect_key(["id"], args), args)

    async def root(ctx: Ctx, inp: Any) -> Any:
        try:
            await ctx.maintain(book, args)
        except EffectFailedError:
            return ctx.end("gave up")
        return "booked"

    res = invoke(_with_book(root), values={outcome_key(e0): outcome("failed", error="no rooms")})
    assert (res.status, res.output, res.finished) == ("done", "gave up", True)
