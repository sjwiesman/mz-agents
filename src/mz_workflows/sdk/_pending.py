"""Things a workflow waits for."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Coroutine, Generator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import GenericAlias
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar

from mz_workflows.protocol.identity import (
    approval_fingerprint,
    call_fingerprint,
    material_of,
)
from mz_workflows.protocol.keys import (
    after_key,
    child_race_name,
    child_result_key,
    confirm_race_name,
    decision_key,
    event_page_key,
    loop_of,
    outcome_key,
    parse_key,
    result_key,
    row_id_text,
    undoable_key,
)
from mz_workflows.protocol.models import (
    BUDGET_EXCEEDED,
    Approval,
    Call,
    Child,
    ObserveCall,
    ScopeDone,
)
from mz_workflows.sdk._round import ABSENT, TIMED_OUT
from mz_workflows.sdk._scopes import first_scope, step_scope
from mz_workflows.sdk.errors import (
    BudgetExceededError,
    ChildFailedError,
    ChildInputMismatchError,
    ChildTimeoutError,
    EffectAbandonedError,
    EffectError,
    EffectFailedError,
    EffectSupersededError,
    EffectTimeoutError,
    EffectUndoneError,
    EffectUnknownError,
    NeedKeys,
    ObservableTimeoutError,
    SignalTimeoutError,
    StepInputChangedError,
    Suspend,
    UsageError,
)
from mz_workflows.sdk.jsonable import from_json, to_identity_json, to_json
from mz_workflows.sdk.timescale import ms

if TYPE_CHECKING:
    from mz_workflows.sdk.ctx import Ctx
    from mz_workflows.sdk.declarations import StepFn, View

R = TypeVar("R")
T = TypeVar("T")

ApprovalOutcome = Literal["approved", "rejected", "edited", "timed_out"]


@dataclass(frozen=True)
class Decision:
    """A person's answer to `ctx.approval`.

    outcome   "approved", "rejected", "edited", or "timed_out" when the approval's
              timeout won. A timed-out Decision carries no other field.
    note      the reviewer's free-text note, if any.
    approver  who answered.
    edited    the reviewer's replacement for `show` when outcome is "edited",
              as raw JSON. Validate it before acting on it.
    """

    outcome: ApprovalOutcome
    note: str | None = None
    approver: str | None = None
    edited: Any = None


class Pending(Generic[T]):
    """Something a workflow waits for.

    `ctx.observe`, `ctx.approval`, `ctx.child`, `ctx.sleep`, `ctx.first`,
    `ctx.maintain` and `ctx.commit` return one. Creating one does nothing,
    except for `ctx.maintain` and `ctx.commit`, which declare their effect at
    once. Awaiting it
    records its emission and looks its key up: it returns the value, or ends the
    round.

    A body must await every Pending it creates, directly or through `ctx.all`.
    One that is never awaited would silently do nothing, so the run fails with
    UsageError naming where it was created. The exception is an EffectHandle:
    left unawaited, its effect is fire and forget."""

    _must_await = True
    # The type its value is validated into, for `ctx.first` answering from its seal.
    _type: Any = Any

    def __init__(self, ctx: Ctx, what: str) -> None:
        self._ctx = ctx
        self._round = ctx._round
        self._awaited = False
        self._what = what
        # Where user code created it, for the "never awaited" error.
        frame = sys._getframe(3)  # Pending <- subclass <- the Ctx method <- user code
        self._where = f"{os.path.basename(frame.f_code.co_filename)}:{frame.f_lineno}"
        ctx._round.pending.append(self)

    def _resolve(self) -> T:
        """The value, or raises Suspend to wait for it, or NeedKeys for keys the snapshot lacks."""
        raise NotImplementedError

    def __await__(self) -> Generator[Any, None, T]:
        self._awaited = True
        return self._resolve()
        yield  # pragma: no cover - makes this a generator, though nothing ever yields


class _Call(Pending[Any]):
    """An observation."""

    def __init__(
        self,
        ctx: Ctx,
        what: str,
        request: ObserveCall,
        output: Any,
        error: type[Exception],
        timeout: timedelta | None = None,
    ) -> None:
        super().__init__(ctx, what)
        self.request = request
        self.output = output
        self._type = output
        self.error = error
        self.timeout = timeout

    def _resolve(self) -> Any:
        ctx, rnd = self._ctx, self._round
        fp = call_fingerprint(ctx.workflow.name, ctx.key, self.request, rnd.scope)
        try:
            val = rnd.await_key(result_key(fp), timeout=self.timeout, race=f"call:{fp}")
        except Suspend:
            # Only an unanswered call is emitted: an answered one is already in the ledger.
            rnd.calls.setdefault(
                fp, Call(fingerprint=fp, kind=self.request.kind, request=self.request, scope=rnd.scope)
            )
            raise
        if val is TIMED_OUT:
            raise ObservableTimeoutError(f"{self._what} got no answer in {self.timeout}")
        if val.get("error") is not None:
            raise self.error(val["error"])
        return from_json(self.output, val.get("result"))


class PendingApproval(Pending[Decision]):
    """A request for a person's approval, from `ctx.approval`. Await it for the Decision."""

    def __init__(
        self, ctx: Ctx, name: str, show: Any, material: Sequence[str] | None, queue: str, timeout: timedelta | None
    ) -> None:
        super().__init__(ctx, "ctx.approval")
        self.name, self.show, self.material, self.queue, self.timeout = name, show, material, queue, timeout
        self._type = Decision

    def _fingerprint(self) -> tuple[str, Any, Any]:
        ctx, rnd = self._ctx, self._round
        show = to_identity_json(self.show)
        material = material_of(show, self.material)
        return approval_fingerprint(ctx.workflow.name, ctx.case_id, self.name, material, rnd.scope), show, material

    @property
    def answered(self) -> bool:
        """Whether awaiting it returns at once: a person has answered, or its `timeout` has passed.
        Reading it does not ask: only awaiting does. A body that reads it and does not await asks
        nobody.

            request = ctx.approval("send", show=mail, queue="ap")
            if request.answered or ctx.outcome(email, mail, once_per="row") is None:
                decision = await request

        It is a read: the body runs again when an answer arrives."""
        self._awaited = True  # Looked at on purpose: not "never awaited, so it did nothing".
        try:
            self._round.await_key(
                result_key(self._fingerprint()[0]), timeout=self.timeout, race=self._round.scoped(self.name)
            )
        except Suspend:
            return False
        return True

    def _resolve(self) -> Decision:
        rnd = self._round
        fp, show, material = self._fingerprint()
        prior = rnd.approvals.get((rnd.scope, self.name))
        if prior is not None and prior.fingerprint != fp:
            raise UsageError(
                f"approval {self.name!r} asked twice in one run with different material; use distinct names"
            )
        rnd.approvals[(rnd.scope, self.name)] = Approval(
            fingerprint=fp, name=self.name, queue=self.queue, show=show, material=material, scope=rnd.scope
        )
        val = rnd.await_key(result_key(fp), timeout=self.timeout, race=rnd.scoped(self.name))
        if val is TIMED_OUT:
            return Decision(outcome="timed_out")
        answer = val.get("result") or {}
        outcome: Any = answer.get("outcome")  # One of ApprovalOutcome, written by the runtime.
        return Decision(
            outcome=outcome, note=answer.get("note"), approver=answer.get("approver"), edited=answer.get("edited")
        )


@dataclass(frozen=True)
class EffectOutcome:
    """What became of an effect, from `ctx.outcome` or `EffectHandle.outcome`.

    state   the final state: "confirmed", "failed", "unknown", "compensated" or "superseded".
    result  what the action body returned for a confirmed or compensated effect, or the result an
            operator recorded for an `unknown` effect taken as `done`.
    error   the EffectError an await would raise, or None for a confirmed effect and an `unknown`
            one taken as `done`.
    """

    state: str
    result: Any = None
    error: EffectError | None = None

    @property
    def stored_failure(self) -> bool:
        """Whether the effect is `failed`, or `unknown` and abandoned by an operator. Each is stored and
        never changes, which makes it fit to report. They are different facts: a `failed` effect is known
        not to have written, while an abandoned one may have written and keeps its key."""
        return self.state == "failed" or isinstance(self.error, EffectAbandonedError)

    @property
    def reissuable(self) -> bool:
        """Whether `error` may be passed as `reissue=`: a `failed` effect, and a `compensated` one, which
        only a maintained effect becomes. False for `superseded`, `unknown` and abandoned."""
        return self.state in ("failed", "compensated")


def effect_outcome(
    val: Any, eid: str, issue: int, result_type: Any, *, action: str | None = None, key: str | None = None
) -> EffectOutcome:
    """The outcome an `outcome:` value states, with the error an await raises for it. An `unknown`
    effect's outcome carries EffectUnknownError: its decision is read apart."""
    state = val.get("state")
    ids = {"issue": issue, "action": action, "key": key}
    if state == "confirmed":
        return EffectOutcome(state, from_json(result_type, val.get("result")))
    if state == "compensated":
        result = from_json(result_type, val.get("result"))
        return EffectOutcome(
            state, result, EffectUndoneError(eid, state, f"effect {eid} was undone", result=result, **ids)
        )
    error = val.get("error")
    message = None if error is None else f"effect {eid} is {state}: {error}"
    if state == "failed" and isinstance(error, str) and error.startswith(BUDGET_EXCEEDED):
        budget = error[len(BUDGET_EXCEEDED) :]
        return EffectOutcome(state, None, BudgetExceededError(eid, state, message, budget=budget, **ids))
    cls = {"unknown": EffectUnknownError, "superseded": EffectSupersededError}.get(state, EffectFailedError)
    return EffectOutcome(state, None, cls(eid, state, message, **ids))


def decided_outcome(
    d: Any, eid: str, issue: int, result_type: Any, *, action: str | None = None, key: str | None = None
) -> EffectOutcome:
    """The outcome of an `unknown` effect an operator decided `done` or `abandon`."""
    if d.get("choice") == "done":
        return EffectOutcome("unknown", from_json(result_type, d.get("result")))
    note = d.get("note")
    message = f"effect {eid} was abandoned by {d.get('decided_by')}" + (f": {note}" if note else "")
    error = EffectAbandonedError(
        eid, "unknown", message, issue=issue, action=action, key=key, decided_by=d.get("decided_by")
    )
    return EffectOutcome("unknown", None, error)


class EffectHandle(Pending[R]):
    """A side effect the workflow asked for.

    One declared effect, as `ctx.maintain` and `ctx.commit` return it. `effect_id`, `action` and
    `issue` name it. Await it for what the action body returned, or leave it
    unawaited to fire and forget."""

    _must_await = False

    def __init__(
        self,
        ctx: Ctx,
        effect_id: str,
        action: str,
        issue: int,
        result_type: Any,
        timeout: timedelta | None,
        *,
        what: str = "ctx.maintain",
        on_unknown: Literal["wait", "raise"] = "wait",
    ) -> None:
        super().__init__(ctx, what)
        self.effect_id, self.action, self.issue = effect_id, action, issue
        self.result_type, self.timeout = result_type, timeout
        self.on_unknown = on_unknown
        self._type = result_type

    @property
    def state(self) -> str | None:
        """The effect's final state, such as "confirmed" or "failed", or None while it has none.
        Reading it does not wait: the body goes on, and runs again when the effect gets a state."""
        val = self._round.probe([outcome_key(self.effect_id)])[0]
        return None if val is ABSENT else val.get("state")

    @property
    def confirmed(self) -> bool:
        """Whether the effect happened. Use it to act on an outcome without waiting for it:

            booking = ctx.maintain(book_hotel, Hotel(trip_id=ctx.key, hotel_id=choice))
            if booking.confirmed:
                ctx.commit(send_confirmation, ...)
            return choice

        `await booking` keeps the run pending, and a pending run holds what earlier runs declared.
        An effect that takes another's place under the same business key is then never sent,
        because the one it replaces is never undone. Reading `confirmed` lets the run finish."""
        return self.state == "confirmed"

    @property
    def settled(self) -> bool:
        """Whether the effect has a final state, so that awaiting it returns or raises at once."""
        return self.state is not None

    @property
    def outcome(self) -> EffectOutcome | None:
        """What became of the effect, read without waiting, as `ctx.outcome` reads it: None while it has
        no final state, or is `unknown` with no operator's decision. After the decision `reissue` it is
        the outcome of the next issue. The body runs again when it changes."""
        return self._ctx._outcome_from(self.effect_id, self.issue, self.result_type)

    def _key(self) -> str | None:
        e = self._round.effects.get(self.effect_id)
        return None if e is None else e.key

    def _resolve(self) -> R:
        rnd = self._round
        eid = self.effect_id
        val = rnd.await_key(outcome_key(eid), timeout=self.timeout, race=confirm_race_name(eid))
        if val is TIMED_OUT:
            raise EffectTimeoutError(
                eid,
                "timed_out",
                f"effect {eid} not confirmed in {self.timeout}",
                issue=self.issue,
                action=self.action,
                key=self._key(),
            )
        if val.get("state") == "unknown" and self.on_unknown == "wait":
            return self._decided()
        out = effect_outcome(val, eid, self.issue, self.result_type, action=self.action, key=self._key())
        if out.error is not None:
            raise out.error
        return out.result

    def _decided(self) -> R:
        """What awaiting an `unknown` effect gives once an operator decided it: `done` returns the recorded
        result, `abandon` raises EffectAbandonedError, and `reissue` declares the effect's next issue in
        place of this one and gives that effect's outcome. Ends the round pending until there is a
        decision."""
        rnd, eid = self._round, self.effect_id
        key = decision_key(eid)
        d = rnd.get(key)
        if d is ABSENT:
            raise Suspend([key])
        if d.get("choice") == "reissue":
            return self._ctx._reissue_unknown(self)._resolve()
        out = decided_outcome(d, eid, self.issue, self.result_type, action=self.action, key=self._key())
        if out.error is not None:
            raise out.error
        return out.result


class Timer(Pending[None]):
    """A timer, from `ctx.sleep` or `ctx.sleep_until`. Await it to wait for its deadline, or read
    `fired` to act on it without waiting.

    A run that waits only on timers not yet due is a timed wait: the engine accepts it as the case's
    decision until the earliest deadline, so what it declared stands and what earlier runs declared that
    it has not reached is withdrawn."""

    def __init__(self, ctx: Ctx, name: str, until: datetime | None, duration: timedelta | None) -> None:
        super().__init__(ctx, "ctx.sleep")
        self.name, self.until, self.duration = name, until, duration
        self._type = None

    def _key(self) -> str:
        return after_key(self._ctx.workflow.name, self._ctx.case_id, self._round.scoped(self.name))

    @property
    def fired(self) -> bool:
        """Whether the deadline has passed. Reading it does not wait: the run goes on, and the body runs
        again when the timer fires. It counts as awaiting the timer.

            if ctx.sleep_until(inv.due_at + p.suspend_after, name="suspend").fired:
                ctx.maintain(suspend, Suspension(customer_id=inv.customer_id, invoice_id=ctx.key))
                return "suspended"
            return "dunning"

        Both forms withdraw what the body declared once the deadline passed when a change moves it out.
        `fired` also gives an else-branch, a current outcome (the run is done), and deadlines that act
        independently of one another, where awaits in sequence make each wait for the one before. Inside a
        step or an iteration, await: a false `fired` lets the scope end, and its seal fixes it."""
        self._awaited = True  # Looked at on purpose: not "never awaited, so it did nothing".
        return self._round.timer_fired(self._key(), after=self.duration, at=self.until)

    def _resolve(self) -> None:
        key = self._key()
        if not self._round.timer_fired(key, after=self.duration, at=self.until):
            raise Suspend([key])


class _Until(Pending[Any]):
    """A wait until a row exists and, given a predicate, matches it."""

    def __init__(
        self,
        ctx: Ctx,
        view: View[Any],
        key: Any,
        fields: tuple[str, ...] | None,
        predicate: Callable[[Any], bool] | None,
        timeout: timedelta | None,
        name: str | None,
    ) -> None:
        super().__init__(ctx, "rows.until")
        self.view, self.key, self.fields, self.predicate, self.timeout = view, key, fields, predicate, timeout
        self._type = view.row | None
        self.name = name if name is not None else f"{view.relation}:{row_id_text(key)}"

    def _resolve(self) -> Any:
        ctx, rnd = self._ctx, self._round
        row = ctx._read(self.view, self.key, self.fields)
        if row is not None and (self.predicate is None or self.predicate(row)):
            return row
        rows = ctx._row_keys(self.view, self.key, self.view.columns if self.fields is None else self.fields)
        if self.timeout is None:
            raise Suspend(rows)
        key = after_key(ctx.workflow.name, ctx.case_id, rnd.scoped(f"until:{self.name}"))
        if not rnd.timer_fired(key, after=self.timeout):
            raise Suspend([key, *rows])
        return None


class _Signal(Pending[Any]):
    """A wait for a message sent to the case."""

    def __init__(self, ctx: Ctx, name: str, timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.signal")
        self.name, self.timeout = name, timeout

    def _resolve(self) -> Any:
        ctx, rnd = self._ctx, self._round
        key = event_page_key(ctx.workflow.name, ctx.case_id, self.name, 0)
        val = rnd.await_key(key, timeout=self.timeout, race=rnd.scoped(f"signal:{self.name}"))
        if val is TIMED_OUT:
            raise SignalTimeoutError(self.name, self.timeout)
        return val[0]


class _Undo(Pending[None]):
    """A request to take back the changes this case made."""

    def __init__(self, ctx: Ctx) -> None:
        super().__init__(ctx, "ctx.undo")
        self._type = None

    def _resolve(self) -> None:
        ctx, rnd = self._ctx, self._round
        key = undoable_key(ctx.workflow.name, ctx.case_id)
        val = rnd.get(key)
        val = {} if val is ABSENT else val
        waits = self._in_flight(val.get("open") or [])
        if waits is not None:
            raise Suspend([key, *waits])
        for e in val.get("undoable") or []:  # Newest confirmed first.
            action = ctx._actions.get(e["action"])
            if action is None or action.undo is None:
                raise UsageError(
                    f"effect {e['effect_id']} of {e['action']} has an undo, but this app does "
                    f"not serve {e['action']} with undo="
                )
            handle = ctx._declare(action.undo, action.undo_of(e["args"], e["result"]), compensates=e["effect_id"])
            handle._awaited = True
            handle._resolve()  # One at a time: waits here until this undo confirms.

    def _in_flight(self, open_effects: list[dict[str, Any]]) -> list[str] | None:
        """What `ctx.undo()` waits for, or None when nothing: an effect the case owns that is `in_flight`,
        or `unknown` with no decision; an `unsent` one this round declared or declared in a step or
        iteration this round reached; and every effect this round declared that has no outcome yet.
        Returns the `outcome:` keys among them that have no value, each a read of the run. An unsent
        effect only an earlier run named is held and is not waited for: the gate never sends it."""
        rnd = self._round
        declared = {eid for eid, e in rnd.effects.items() if e.compensates is None}
        reached, loops = self._reached()
        undecided = False
        watch = set(declared)
        for e in open_effects:
            if e["state"] == "unknown":
                undecided = True  # Its decision changes `open`, which this round read.
            elif e["state"] == "in_flight" or e["effect_id"] in declared or _reaches(e, reached, loops):
                watch.add(e["effect_id"])
        eids = sorted(watch)
        waits = [
            outcome_key(eid)
            for eid, v in zip(eids, rnd.probe([outcome_key(e) for e in eids]), strict=True)
            if v is ABSENT
        ]
        return waits if waits or undecided else None

    def _reached(self) -> tuple[set[str], set[str]]:
        """The sealed steps and iterations this round read the seal of, and the loops whose checkpoint it
        read, which reach every sealed iteration of the loop."""
        rnd = self._round
        sealed: set[str] = set()
        loops: set[str] = set()
        for k in rnd.reads:
            if k.startswith("sealed:"):
                v = rnd.peek(k)
                if isinstance(v, dict) and v.get("status") == "done":
                    sealed.add(parse_key(k).components[2])
            elif k.startswith("checkpoint:"):
                loops.add(parse_key(k).components[2])
        return sealed, loops


def _reaches(effect: dict[str, Any], sealed: set[str], loops: set[str]) -> bool:
    """Whether an effect of `open` was declared in a step or iteration this round reached."""
    return any(_within(s, sealed, loops) for s in effect.get("scopes") or [])


def _within(scope: str, sealed: set[str], loops: set[str]) -> bool:
    """Whether `scope` is a sealed scope in `sealed`, an iteration of a loop in `loops`, or a scope
    inside one of them."""
    parts = scope.split("/")
    for n in range(1, len(parts) + 1):
        outer = "/".join(parts[:n])
        it = loop_of(outer)
        if outer in sealed or (it is not None and it[0] in loops):
            return True
    return False


class _Child(Pending[Any]):
    """A case of another workflow that this one starts and waits for."""

    def __init__(
        self,
        ctx: Ctx,
        workflow: str,
        case_id: str,
        input: Any,
        output: Any,
        timeout: timedelta | None,
        retain: timedelta | None,
    ) -> None:
        super().__init__(ctx, "ctx.child")
        self.workflow, self.case_id, self.input, self.output = workflow, case_id, input, output
        self.timeout, self.retain = timeout, retain
        self._type = output

    def _resolve(self) -> Any:
        """Declares the child with its input, and returns what it returned. Declared twice in one run,
        the child keeps the longer retention, and no expiry when either has none."""
        ctx, rnd = self._ctx, self._round
        wf, case_id = self.workflow, self.case_id
        if wf not in ctx._allowed_children:
            raise UsageError(f"{ctx.workflow.name} may not start {wf}; add it to Workflow(children=...)")
        inp = to_json(self.input)
        retain_ms = None if self.retain is None else ms(self.retain)
        prior = rnd.children.get((wf, case_id))
        if prior is None:
            child = Child(workflow=wf, case_id=case_id, input=inp, retain_ms=retain_ms, scope=rnd.scope)
        elif prior.input != inp:
            raise UsageError(f"child {wf}/{case_id} started twice with different input")
        else:
            child = rnd.tagged(prior, rnd.scope)
            kept = None if prior.retain_ms is None or retain_ms is None else max(prior.retain_ms, retain_ms)
            if kept != child.retain_ms:
                child = child.model_copy(update={"retain_ms": kept})
        rnd.children[(wf, case_id)] = child
        key = child_result_key(wf, case_id)
        val = rnd.await_key(key, timeout=self.timeout, race=rnd.scoped(child_race_name(wf, case_id)))
        if val is TIMED_OUT:
            raise ChildTimeoutError(wf, case_id, self.timeout)
        if val.get("input") != inp:
            raise ChildInputMismatchError(self.workflow, self.case_id, inp, val.get("input"))
        if val.get("status") == "failed":
            raise ChildFailedError(self.workflow, self.case_id, val.get("error"))
        return from_json(self.output, val.get("output"))


class _Step(Pending[Any]):
    """A part of a workflow that runs once. Its result is saved."""

    def __init__(self, ctx: Ctx, step: StepFn[Any], args: tuple[Any, ...], key: Any, timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.step")
        self.step, self.args, self.key, self.timeout = step, args, key, timeout
        self._type = step.result_type

    def _resolve(self) -> Any:
        ctx, rnd = self._ctx, self._round
        fn = self.step
        if fn.workflow is not ctx.workflow.origin:
            raise UsageError(f"{fn!r} is a step of {fn.workflow.name}, not of {ctx.workflow.origin.name}")
        if len(self.args) != len(fn.param_types):
            raise UsageError(f"{fn!r} takes {len(fn.param_types)} args, not {len(self.args)}")
        inp = {"args": to_identity_json(list(self.args))}
        scope, generation, val = rnd.live_seal(lambda g: rnd.scoped(step_scope(fn, self.args, self.key, g)))
        if val is not ABSENT:
            return self._sealed_output(val, inp)
        output = self._run(scope, generation)
        out = to_json(output)
        rnd.scopes_done[scope] = ScopeDone(scope=scope, output=out, input=inp)
        return from_json(fn.result_type, out)

    def _sealed_output(self, val: Any, inp: dict[str, Any]) -> Any:
        if val.get("input") != inp:
            got = val.get("input")
            raise StepInputChangedError(
                f"step {self.step.name} with key {self.key!r}",
                inp["args"],
                got.get("args") if isinstance(got, dict) else got,
            )
        return from_json(self.step.result_type, val.get("output"))

    def _run(self, scope: str, generation: int) -> Any:
        """Runs the step's body in its scope. With a timeout, a step that still waits once the deadline
        passed raises ChildTimeoutError."""
        ctx, rnd, fn = self._ctx, self._round, self.step
        args = [from_json(t, to_json(a)) for t, a in zip(fn.param_types, self.args, strict=False)]
        try:
            with rnd.in_scope(scope, generation):
                return drive(fn._fn(ctx, *args))
        except Suspend as e:
            if self.timeout is None:
                raise
            timer = after_key(ctx.workflow.name, ctx.case_id, f"{scope}/timeout")
            if not rnd.timer_fired(timer, after=self.timeout):
                raise Suspend([*e.keys, timer]) from None
            raise ChildTimeoutError(ctx.workflow.name, f"{ctx.case_id}/{scope}", self.timeout) from None


def drive(coro: Coroutine[Any, Any, Any]) -> Any:
    """Runs a body or step coroutine to completion without an event loop. Every ctx await
    resolves synchronously, so the coroutine never yields. If it yields, it awaited
    something other than ctx, which is a UsageError."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        coro.close()
    raise UsageError("a body awaited something other than ctx (bodies may not do their own I/O)")


class _All(Pending[tuple[Any, ...]]):
    """A wait for several things at once."""

    def __init__(self, ctx: Ctx, items: Sequence[Pending[Any] | None]) -> None:
        super().__init__(ctx, "ctx.all")
        self.items = items
        for item in items:
            if item is not None:
                item._awaited = True  # Awaited through this.
        self._type = GenericAlias(tuple, tuple(Any if item is None else item._type for item in items))

    def _resolve(self) -> tuple[Any, ...]:
        # Every item is looked up even after one waits or fails, so a single round
        # collects every unknown key. Precedence: needs, then waiting, then the
        # first error.
        values: list[Any] = []
        missing: list[str] = []
        waiting: list[str] = []
        errors: list[Exception] = []
        for item in self.items:
            if item is None:
                values.append(None)
                continue
            try:
                values.append(item._resolve())
            except NeedKeys as e:
                missing += [k for k in e.keys if k not in missing]
                values.append(None)
            except Suspend as e:
                waiting += [k for k in e.keys if k not in waiting]
                values.append(None)
            except Exception as e:  # noqa: BLE001 - re-raised once every item has been looked up
                errors.append(e)
                values.append(None)
        if missing:
            raise NeedKeys(missing)
        if waiting:
            raise Suspend(waiting)
        if errors:
            raise errors[0]
        return tuple(values)


class _First(Pending[tuple[int, Any]]):
    """A wait for whichever of several things happens first."""

    def __init__(self, ctx: Ctx, waits: Sequence[Pending[Any]], name: str) -> None:
        super().__init__(ctx, "ctx.first")
        self.waits, self.name = waits, name
        for wait in waits:
            wait._awaited = True  # Awaited through this.

    def _resolve(self) -> tuple[int, Any]:
        rnd = self._round
        scope, generation, val = rnd.live_seal(lambda g: rnd.scoped(first_scope(self.name, g)))
        if val is not ABSENT:
            out = val.get("output") or {}
            index = out.get("index")
            if not isinstance(index, int) or not 0 <= index < len(self.waits):
                raise UsageError(
                    f"ctx.first({self.name!r}) was sealed with wait {index}, and this run "
                    f"passes {len(self.waits)} waits"
                )
            return index, from_json(self.waits[index]._type, out.get("value"))
        if scope in rnd.firsts:
            raise UsageError(f"ctx.first(name={self.name!r}) reached twice in one run; give each its own name")
        rnd.firsts.add(scope)
        with rnd.in_scope(scope, generation):
            return self._race(scope)

    def _race(self, scope: str) -> tuple[int, Any]:
        """The earliest wait in argument order that resolves wins. A wait whose keys this round does not
        know yet comes before every later one, so the round learns them first."""
        rnd = self._round
        missing: list[str] = []
        waiting: list[str] = []
        for index, wait in enumerate(self.waits):
            try:
                value = wait._resolve()
            except NeedKeys as e:
                missing += [k for k in e.keys if k not in missing]
                continue
            except Suspend as e:
                waiting += [k for k in e.keys if k not in waiting]
                continue
            except Exception:
                if missing:
                    break
                raise
            if missing:
                break
            rnd.scopes_done[scope] = ScopeDone(scope=scope, output={"index": index, "value": to_json(value)})
            return index, value
        if missing:
            raise NeedKeys(missing)
        raise Suspend(waiting)
