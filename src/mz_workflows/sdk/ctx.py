"""`ctx` is the toolbox a workflow uses for everything it does.

A body runs from the top on every attempt, and every ctx read or await looks one key
up in the snapshot the runtime sent with the invocation:

- present: the value is returned at once.
- absent: the body waits. The run is recorded as `pending`, and the body re-runs
  when the key appears.
- unknown: the attempt ends, the worker fetches the key from the runtime at the
  same `read_at`, and the body runs again from the top.

So a body must be a function of what it reads through ctx: no I/O, wall clock or
randomness of its own (use `ctx.now`). Everything it reads or declares (calls,
approvals, effects, children, logs) is recorded as the run's emission, and a
change to anything it read re-runs it.

The round's snapshot and what the body recorded so far live in `_round`, wait
resolution in `_pending`, checkpointed iteration in `_loops`, and scope names in
`_scopes`. This module assembles those behind the public context methods.
"""

from __future__ import annotations

import inspect
import math
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, NoReturn, TypeVar, overload

from pydantic import BaseModel

from mz_workflows.protocol.identity import (
    budget_part,
    commit_effect_id,
    effect_id,
    effect_key,
    obligation_id,
    obligation_scope,
)
from mz_workflows.protocol.keys import (
    decision_key,
    obligation_key,
    outcome_key,
    released_key,
    row_id_text,
    row_key,
    split_stay,
    standing_key,
)
from mz_workflows.protocol.models import (
    Effect,
    InvokeRequest,
    LogEntry,
    ObserveCall,
    Spend,
)
from mz_workflows.sdk._fold import Transition, _Fold, fold_id, transition_id
from mz_workflows.sdk._loops import Each, Events, Loop
from mz_workflows.sdk._pending import (
    EffectHandle,
    EffectOutcome,
    Pending,
    PendingApproval,
    Timer,
    _All,
    _Call,
    _Child,
    _First,
    _Signal,
    _Step,
    _Undo,
    _Until,
    decided_outcome,
    effect_outcome,
)
from mz_workflows.sdk._round import ABSENT, Round
from mz_workflows.sdk._standing import Standing, StandingEffect
from mz_workflows.sdk.errors import (
    EffectAbandonedError,
    EffectError,
    EffectFailedError,
    EffectSupersededError,
    EffectUndoneError,
    EffectUnknownError,
    ObservableError,
    Suspend,
    UsageError,
)
from mz_workflows.sdk.jsonable import from_json, normalize_world, to_identity_json, to_json
from mz_workflows.sdk.timescale import ms

if TYPE_CHECKING:
    from mz_workflows.sdk.declarations import Action, Observable, StepFn, View, Workflow

A = TypeVar("A")
R = TypeVar("R")
T = TypeVar("T")
M = TypeVar("M", bound=BaseModel)
D = TypeVar("D")
T1 = TypeVar("T1")
T2 = TypeVar("T2")
T3 = TypeVar("T3")
T4 = TypeVar("T4")

S = TypeVar("S")
LogLevel = Literal["debug", "info", "warning", "error"]


def _partial(model: Any, data: dict[str, Any]) -> Any:
    """An instance of `model` holding only the fields in `data`, each validated
    against its annotation. Every other field raises AttributeError."""
    vals = {f: from_json(model.model_fields[f].annotation, v) for f, v in data.items()}
    inst = model.model_construct(_fields_set=set(vals), **vals)
    for f in model.model_fields:
        if f not in vals:
            inst.__dict__.pop(f, None)
    return inst


class Rows(Generic[M]):
    """The rows of a view, read by key like a dict: what `ctx.rows`
    returns. Every read but a peek is a premise of the run, as of `ctx.now`.

    `rows[key]` waits while the row is absent, `rows.get(key, default=None)`
    returns `default`, `key in rows` tells whether the row exists (a premise
    on every field read), and `await rows.until(key, predicate)` waits for the
    row to match, optionally with a deadline. `rows.peek(key)` reads the row
    without making it a premise. A view cannot be iterated or measured: a run
    depends only on the keys it reads."""

    __slots__ = ("_ctx", "_fields", "_view")

    def __init__(self, ctx: Ctx, view: View[M], fields: tuple[str, ...] | None) -> None:
        self._ctx, self._view, self._fields = ctx, view, fields

    def __getitem__(self, key: Any) -> M:
        return self._ctx._require(self._view, key, self._fields)

    @overload
    def get(self, key: Any) -> M | None: ...
    @overload
    def get(self, key: Any, default: D) -> M | D: ...
    def get(self, key: Any, default: Any = None) -> Any:
        row = self._ctx._read(self._view, key, self._fields)
        return default if row is None else row

    def __contains__(self, key: Any) -> bool:
        return self._ctx._read(self._view, key, self._fields) is not None

    def peek(self, key: Any) -> M | None:
        """The row `key` at the run's instant, or None when it is absent, as `get` reads it, but not a
        premise of the run: a change to it does not run the case again and does not keep the run from
        being accepted. It never waits.

            limit = ctx.rows(policy, fields=("refund_limit",)).peek("default")  # used, not followed

        A peek holds until a premise of its scope changes. When the case runs again after its run waited,
        each peek made again in the same step or iteration returns the value the waiting run saw, so the
        requests built from it are the ones already answered, unless a premise read in that step or
        iteration, or in one inside it, changed. A peek in the body is refreshed by any premise change.
        The first peek of a key in a new step or iteration reads the row as it is now.

        A peeked value takes effect on whatever change next runs the case. A refund body that peeks the
        policy limit does nothing when finance lowers it; a week later an address edit runs the case again
        and the refund flips to needing approval. Peek what the decision may lag on (a row the case itself
        writes, a noisy field such as `updated_at`, a setting that should apply from a case's next natural
        run), never what it must follow. A key the run also reads is a premise. `Client.peeked` and
        `mz-workflows why` list the peeks that changed since the run."""
        return self._ctx._read(self._view, key, self._fields, peek=True)

    @overload
    def until(
        self, key: Any, predicate: Callable[[M], bool] | None = None, *, name: str | None = None
    ) -> Pending[M]: ...
    @overload
    def until(
        self, key: Any, predicate: Callable[[M], bool] | None = None, *, timeout: timedelta, name: str | None = None
    ) -> Pending[M | None]: ...
    def until(
        self,
        key: Any,
        predicate: Callable[[M], bool] | None = None,
        *,
        timeout: timedelta | None = None,
        name: str | None = None,
    ) -> Pending[Any]:
        """Waits until the row `key` exists and, given `predicate`, `predicate(row)`
        holds. Await it for the row. Without a predicate it waits only for the
        row to exist, as `rows[key]` does, but can take a deadline.

            shipped = await ctx.rows(shipments, fields=("status",)).until(
                tracking_no, lambda s: s.status == "delivered", timeout=timedelta(days=7)
            )
            if shipped is None:
                return "late"

        With `timeout`, it returns None once the deadline passes first. The
        deadline is fixed when the body first waits, as with `sleep`, and is
        named `name`, by default after the relation and key. Only the fields
        the rows were bound with are read, so the wait wakes only when one of
        them changes, and the predicate sees a row holding just those. The row
        is read on every run, so a later run returns it as soon as the
        predicate holds, even after a timeout returned None."""
        self._ctx._not_in_fold("wait for a row")
        self._ctx._no_check("wait")
        return _Until(self._ctx, self._view, key, self._fields, predicate, timeout, name)

    def __iter__(self) -> NoReturn:
        # Without this, Python iterates a class with __getitem__ as rows[0], rows[1], ...
        raise TypeError(f"{self._view.relation}: rows are read by key, not iterated")

    def __repr__(self) -> str:
        return f"Rows({self._view.relation})"


class End:
    """What `ctx.end(value)` returns: the body returns it to end its case with `value`."""

    __slots__ = ("value",)

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        return f"End({self.value!r})"


class Ctx:
    """The toolbox a workflow uses to read data, observe, wait, and make changes.

    The runtime passes one to every body: `async def body(ctx, input)`.

    key       the case's key: the row key of a case of a cases view, else the
              case ID.
    stay      for a case of a cases view, which stay of its row it is: 0 for
              the first, n for the row's n-th return after leaving.
    case_id   the case ID: `key`, then `<key>~<stay>` for later stays.
    now       the snapshot's time, an aware UTC datetime. Use it instead of the
              wall clock: it is the same on every replay of one round.
    reason    why the body is running (for example "new case" or "read row:...").
              For logs only. A body must not branch on it.
    workflow  the Workflow being run.

    Reads (`rows`, `events`) return at once. Calls, approvals, children
    and sleeps return a Pending to await. `maintain` and `commit` declare an
    effect at once and return a handle to await for its result, or to leave as
    fire and forget. A check (`@action.hold_while`) may only read: anything else
    raises UsageError.
    """

    def __init__(
        self,
        workflow: Workflow,
        request: InvokeRequest,
        allowed_children: Sequence[str],
        views: Collection[View[Any]] = (),
        actions: Mapping[str, Action[Any, Any]] | None = None,
    ) -> None:
        self.workflow = workflow
        self._actions = dict(actions or {})
        self._views = set(views)
        self.case_id: str = request.case_id
        self.key: str = request.case_id
        self.stay: int = 0
        if workflow.cases is not None:
            self.key, self.stay = split_stay(request.case_id)
        self.reason: str = request.reason
        self._now: datetime = datetime.fromtimestamp(request.read_at / 1000, tz=UTC)
        self._allowed_children = set(allowed_children)
        self._round = Round(request, workflow.name)

    def rows(self, view: View[M], *, fields: Sequence[str] | None = None) -> Rows[M]:
        """The rows of `view` as of `ctx.now`, read by key like a
        dict. Each row comes back as an instance of the view's row model.

            order = ctx.rows(orders)[ticket.order_id]         # waits until the row exists
            refund = ctx.rows(refunds).get(ticket.order_id)   # None if there is no row
            if ticket.customer_id in ctx.rows(vip_customers): ...

        `rows[key]` is for a row the body cannot go on without: while it is
        absent the run is recorded as pending, and the body re-runs once the row
        appears. `rows.get(key, default=None)` returns `default` instead. Only
        the fields read are premises, so a change to another column of the row
        does not re-run the body. With `fields`, only those are read, and the
        instance holds only them: reading another raises AttributeError.

            paid = ctx.rows(payments, fields=("refunded_cents",))[ticket.order_id]

        Raises UsageError if the view is not registered on the app
        (`App(views=...)`) or a field is not a field of its row model."""
        self._check_view(view, fields)
        return Rows(self, view, None if fields is None else tuple(fields))

    def _check_view(self, view: View[Any], fields: Sequence[str] | None) -> None:
        if view not in self._views:
            raise UsageError(
                f"view {view.relation} ({view.row.__name__}) is not registered on the app; pass it to App(views=...)"
            )
        if fields is not None:
            undeclared = [f for f in fields if f not in view.columns]
            if undeclared:
                raise UsageError(
                    f"{view.relation}: {undeclared} are not fields of {view.row.__name__} {list(view.columns)}"
                )

    def _read(self, view: View[M], key: Any, fields: Sequence[str] | None, peek: bool = False) -> M | None:
        """The row `key` of `view`, or None if absent, read as a premise or, with `peek`, as a peek."""
        if key is None:
            raise UsageError(f"{view.relation} is keyed by {view.key}; pass a key")
        row_id = row_id_text(key)
        columns = view.columns
        fields = columns if fields is None else tuple(fields)
        keys = [row_key(view.relation, row_id, f) for f in fields]
        vals = self._round.look(keys) if peek else self._round.probe(keys)
        if all(v is ABSENT for v in vals):
            return None
        data = {f: (None if v is ABSENT else normalize_world(v)) for f, v in zip(fields, vals, strict=True)}
        if set(fields) == set(columns):
            return from_json(view.row, data)
        return _partial(view.row, data)

    def _require(self, view: View[M], key: Any, fields: Sequence[str] | None) -> M:
        """`_read`, but an absent row suspends the run on the keys it read."""
        row = self._read(view, key, fields)
        if row is None:
            raise Suspend(self._row_keys(view, key, view.columns if fields is None else fields))
        return row

    def events(self, name: str) -> Events:
        """The payloads of every event of this name sent to the case, oldest first,
        as a read-only sequence that is empty if there are none. A new event
        re-runs the body, which sees the whole sequence again: derive state from
        all of it rather than "the latest" one. The events are read when the
        sequence is first used, and only as much as that use needs: `len` and a
        truth test read the count alone. Events are sent with `Client.send`, and
        a body sees one once the runtime has published it.

            if ctx.events("closed"):
                return ctx.end("closed")

        `ctx.each` over it reads only the events its sealed iterations have
        not consumed, so a run of a long conversation reads no more than a run
        of a short one."""
        self._not_in_fold("read events")
        return Events(self._round, name)

    def observe(
        self,
        observable: Observable[..., T],
        *args: Any,
        expire_after: timedelta | None = None,
        timeout: timedelta | None = None,
    ) -> Pending[T]:
        """Calls a declared observable with positional `args`. Await it for the result,
        validated into the observable's return annotation.

        The call is memoized within the case by (observable, version, args): the body
        runs in a worker only when no answer is recorded, and replays get the
        recorded one. Without `expire_after` the answer is kept for the life of the
        case. With it, the answer expires once `expire_after` has passed and is
        fetched again, and a different answer re-runs the body:

            tracking = await ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10))

        Awaiting raises ObservableError if the recorded answer is an error (the body
        raised PermanentError, or failed on every retry). With `timeout`, it
        raises ObservableTimeoutError (an ObservableError) if no answer is recorded by then.
        The deadline is fixed when the body first awaits the call, and an
        answer recorded after it is ignored."""
        self._no_check("observe")
        req = ObserveCall(
            kind="observe",
            observable=observable.name,
            version=observable.version,
            args=[to_identity_json(a) for a in args],
            expire_after_ms=None if expire_after is None else ms(expire_after),
        )
        return _Call(
            self, f"ctx.observe({observable.name})", req, observable.result_type, ObservableError, timeout=timeout
        )

    def approval(
        self,
        name: str,
        *,
        show: Any,
        material: Sequence[str] | None = None,
        queue: str = "default",
        timeout: timedelta | None = None,
    ) -> PendingApproval:
        """Asks a person for a decision. Await it for a Decision.

        `name` identifies the request within the case. `show` is what the
        reviewer sees (any JSON-able value), listed in `queue` (`Client.approvals`).
        The answer binds to the `material` fields of `show` (default: all of it):
        a re-run that only changes other fields keeps any answer already given,
        while a re-run that changes a material field opens a new request, and the
        old one leaves the queue unanswered. Likewise a request leaves the queue
        when the body stops asking for it.

        With `timeout`, the outcome is "timed_out" if the deadline passes first.
        The deadline is fixed when the body first asks, and an answer arriving
        after it is ignored.

            decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                          queue="refunds", timeout=timedelta(hours=4))
            if decision.outcome == "edited":
                remedy = Remedy.model_validate(decision.edited)

        Raises UsageError if one run asks the same `name` twice with different
        material."""
        self._no_check("ask for approval")
        return PendingApproval(self, name, show, material, queue, timeout)

    @overload
    def child(
        self,
        workflow: Workflow | str,
        key: Any,
        input: Any = None,
        *,
        output: None = None,
        timeout: timedelta | None = None,
        retain: timedelta | None = None,
    ) -> Pending[Any]: ...
    @overload
    def child(
        self,
        workflow: Workflow | str,
        key: Any,
        input: Any = None,
        *,
        output: type[T],
        timeout: timedelta | None = None,
        retain: timedelta | None = None,
    ) -> Pending[T]: ...

    def child(
        self,
        workflow: Workflow | str,
        key: Any,
        input: Any = None,
        *,
        output: Any = None,
        timeout: timedelta | None = None,
        retain: timedelta | None = None,
    ) -> Pending[Any]:
        """Starts, or joins, the case `key` of another workflow. Await it for the
        child's result: the value it ended with (`ctx.end(value)`), validated
        into `output`. A child that ends no case keeps the parent waiting.

        The child case is shared: every parent that starts the same (workflow,
        key) waits on one case, so key children by what makes them the same work.
        Awaiting raises ChildInputMismatchError when the child ran on an input
        other than this parent's, and ChildFailedError when the child's latest
        run failed. With `timeout`, it raises ChildTimeoutError if the child has
        neither finished nor failed by then. The deadline is fixed when the body
        first awaits the child. A child the parent stops waiting for keeps
        running while the parent declares it, and after the parent's case ends.

            verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                      output=FraudVerdict, timeout=timedelta(hours=1))

        With `retain`, the child's result expires `retain` after the child
        finishes: its result disappears, a parent still running reads it again
        and waits, and the next maintenance pass archives the child, so the
        next parent that declares it runs it afresh. Its effects keep their
        identity, so those that already happened are not repeated. A child
        some parent declares without `retain` keeps its result, and one
        declared with several keeps the longest.

            score = await ctx.child(credit_score, customer_id, output=Score, retain=timedelta(days=1))

        The child must be allowed by `Workflow(children=...)` (default: every
        other workflow of the app), or awaiting raises UsageError. It also
        raises UsageError if one run starts the same child twice with different
        input."""
        self._not_in_fold("start a child")
        self._no_check("start a child")
        name = workflow if isinstance(workflow, str) else workflow.name
        return _Child(self, name, row_id_text(key), input, output, timeout, retain)

    def each(self, name: str, items: Sequence[T], *, init: S) -> Each[T, S]:
        """Loops over `items`, each iteration a sealed scope of the case: live
        while it runs, re-running when what it read changes, and fixed once it
        ends. Iteration i sees the state iteration i - 1 left, starting from
        `init`. Read the final state from the loop's `.state` once the loop ends.

            turns = ctx.each("turns", ctx.events("message"), init=Conversation())
            async for it in turns:
                reply = await ctx.observe(respond, it.state, it.item)
                ctx.commit(send, Message(id=f"{ctx.key}/{it.index}", text=reply))
                it.state = it.state.with_turn(it.item, reply)
            return turns.state

        A sealed iteration is not run again: a later run of the body skips the
        loop body for it and starts from the state the newest sealed iteration
        left, so a run reads one seal for the iterations before it, however
        many there are. Over `ctx.events(name)` it also reads only the events
        after the newest sealed iteration, never the whole list. Only what the loop body reads counts against an
        iteration: what code outside the loop reads re-runs the body, but not a
        sealed iteration. An iteration that waits on something outside its loop
        still runs again when that changes. Iteration i is reused only while
        the body's input, `init` and every item up to i are unchanged:
        otherwise awaiting the loop raises StepInputChangedError, so feed it
        append-only items such as events.

        A completed run whose `items` no longer reach an iteration drops it and
        every iteration after it: their effects are orphaned, and those whose
        action declares `undo=` are undone. An iteration reached again after
        that runs afresh, as a step does.

        The loop ends when `items` is exhausted, and an empty `items` never
        enters it. Iterations run one at a time: the body waits at the first
        that waits. Leaving the loop with `break` or an exception ends no
        iteration. Raises UsageError when a body reaches one name twice, or
        calls `ctx.each` inside a step, an iteration, a check or a handler.
        `items` and every state must be JSON-able, and a state that is a model or
        dataclass is validated back into the type of `init`."""
        self._not_in_fold("run ctx.each")
        self._claim("each", name)
        return Each(self._round, name, items, init)

    def loop(self, name: str, *, init: S) -> Loop[S]:
        """Loops until an iteration calls `it.stop()`, each iteration a sealed
        scope of the case, as in `ctx.each`. Iteration i sees the state
        iteration i - 1 left, starting from `init`, and `it.item` is None.
        Read the final state from the loop's `.state` once the loop ends.

            pages = ctx.loop("pages", init=Running())
            async for it in pages:
                page = await ctx.observe(list_page, req.customer_id, it.state.cursor)
                it.state = it.state.add(page)
                if page.next_cursor is None:
                    it.stop()
            return pages.state.totals

        Each sealed iteration is a checkpoint. A later run of the body reads
        only the newest, and starts after it with the state it left, so a run
        costs the same at iteration 200 as at iteration 2. Once the iteration
        that stopped the loop is sealed, a run skips the loop altogether. The
        loop is reused only while the body's input and `init` are unchanged:
        otherwise awaiting it raises StepInputChangedError.

        A completed run that no longer reaches the loop drops every iteration:
        their effects are orphaned, and those whose action declares `undo=`
        are undone. Reached again after that, the loop runs afresh from
        `init`.

        Iterations run one at a time: the body waits at the first that waits.
        Leaving the loop with `break` or an exception ends no iteration.
        Raises UsageError when a body reaches one name twice, or calls
        `ctx.loop` inside a step, an iteration, a check or a handler. Every
        state must be JSON-able, and a state that is a model or dataclass is
        validated back into the type of `init`."""
        self._not_in_fold("run ctx.loop")
        self._claim("loop", name)
        return Loop(self._round, name, init)

    def fold(self, name: str, *, init: S, step: Transition[S, Any], inputs: Any = None) -> Pending[S]:
        """Folds a state through `step`, a pure transition. Await it for the state of the transition that
        returned Stop.

            async def review(r: ReplayCtx, i: int, state: Review, invoice_id: str) -> Continue[Review] | Stop[Review]:
                if i == 0:
                    cents = r.rows(invoices, fields=("cents",))[invoice_id].cents
                    return Continue(Review(cents=cents))
                return Stop(replace(state, pay=state.cents < 5000))

            decision = await ctx.fold("review", init=Review(), inputs=invoice_id, step=review)
            if decision.pay:
                ctx.commit(pay, Payment(invoice_id=invoice_id, cents=decision.cents))

        Transition i runs as `await step(r, i, state, inputs)`, with the state transition i - 1 returned
        (`init` for the first), and returns `Continue(state)` to go on or `Stop(state)` to end. Its reads,
        observations and approvals belong to the code that awaits the fold, in its step or iteration if it
        is in one: a fold is no scope, and is not sealed. A changed read re-runs the body as always, and the
        fold with it.

        `step` is an async function defined at module level, or a static method, and is a function of its
        arguments and what it reads through `r` (a ReplayCtx): pass what it needs in `inputs`, never by
        capture. Every state and `inputs` must be JSON-able; each transition gets its own copy, validated
        back into the type of `init` when that is a model or dataclass. A transition declares nothing, and
        the body's `Ctx` refuses, while one runs, anything `r` does not offer. Folds nest: `r.fold` runs one
        inside a transition. Raises UsageError when `step` is a lambda, closure or bound method, a
        transition returns anything but Continue or Stop, or one place reaches one name twice in a run."""
        self._no_check("fold")
        if not self.workflow.seals:
            raise UsageError("ctx.fold runs in a workflow body, a step or an iteration, not in a handler")
        transition_id(step)
        rnd = self._round
        place = (rnd.scope, tuple(rnd.replay), name)
        if place in rnd.folds:
            raise UsageError(f"ctx.fold({name!r}) reached twice in one place in one run; give each fold its own name")
        rnd.folds.add(place)
        return _Fold(self, name, init, step, inputs, fold_id(*place))

    @property
    def now(self) -> datetime:
        """The snapshot's time, an aware UTC datetime. Use it instead of the wall clock: it is the same on
        every replay of one round. A ctx.fold transition cannot read it: pass the time in `inputs`."""
        self._not_in_fold("read the clock")
        return self._now

    def step(self, step: StepFn[T], *args: Any, key: Any = None, timeout: timedelta | None = None) -> Pending[T]:
        """Runs `step` (a `@wf.step` of this workflow) on `args`. Await it for
        what the step returns, validated into its return annotation.

        A step runs inline, as a sealed scope of the case: live while it runs,
        re-running when what it read changes, and fixed once it returns and
        the runtime seals it. A later run of this body that calls it again gets
        the same result without running it, whatever the step's reads now say.
        Its identity within the case is the step plus `key` when given, else
        the hash of `args`:

        - without `key`, other args are another step instance. One no
          completed run of this body calls any more is unreached: its effects
          are orphaned, and those whose action declares `undo=` are undone.
        - with `key`, other args raise StepInputChangedError.

        A step whose effects were undone that way is no longer fixed. Calling
        it again runs it afresh, and each undone effect it declares again is
        declared under its next issue, so it happens again. Effects that were
        not undone keep their identity, and are not repeated.

            remedy = await ctx.step(choose, ticket)
            summary = await ctx.step(summarize, history, key="summary")

        What the step raises, the await raises. With `timeout`, the await
        raises ChildTimeoutError once the step has waited past the deadline,
        which is fixed when the step first waits. Raises UsageError if `step`
        belongs to another workflow or takes another number of args."""
        self._not_in_fold("run a step")
        self._no_check("run a step")
        return _Step(self, step, args, key, timeout)

    @overload
    def all(self, a: Pending[T1], /) -> Pending[tuple[T1]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], /) -> Pending[tuple[T1, T2]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], c: Pending[T3], /) -> Pending[tuple[T1, T2, T3]]: ...
    @overload
    def all(
        self, a: Pending[T1], b: Pending[T2], c: Pending[T3], d: Pending[T4], /
    ) -> Pending[tuple[T1, T2, T3, T4]]: ...
    @overload
    def all(self, *items: Pending[T]) -> Pending[tuple[T, ...]]: ...
    @overload
    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]: ...

    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]:
        """Awaits several Pendings at once and returns their results as a tuple, in
        order. None entries pass through as None, which suits optional calls.

        Awaiting them one by one would issue them one round at a time. Through
        `ctx.all`, every unanswered call is issued in the same round, so they run
        in parallel:

            intent, tracking = await ctx.all(
                ctx.observe(classify, ticket.body),
                ctx.observe(track, order.tracking_no) if order.tracking_no else None,
            )

        Every item is looked up before anything is raised. If any item waits, the
        whole waits. Otherwise the first error, in item order, is raised."""
        return _All(self, items)

    def first(self, *waits: Pending[Any], name: str) -> Pending[tuple[int, Any]]:
        """Awaits whichever of `waits` resolves first and returns its index and
        value. Once the choice is sealed, the others are dropped: a losing
        approval leaves the queue, and a losing child keeps running while this
        case declares it.

            i, decision = await ctx.first(ctx.approval("refund", show=offer),
                                          ctx.sleep(timedelta(days=2), name="expiry"), name="refund_or_expiry")
            if i == 1:
                return "expired"

        The choice is a sealed scope of the case, `first:<name>`: once the
        runtime seals it, every later run gets the same index and value, and a
        wait that resolves later changes nothing. Until then, when several
        have resolved by the time a run looks, the earliest in argument order
        wins. A wait that raises while no earlier one has resolved makes the
        await raise it, and nothing is sealed. `name` must be unique within
        the step or iteration the body is in, or awaiting raises UsageError."""
        self._not_in_fold("wait on the first of several")
        self._no_check("wait on the first of several")
        if not waits:
            raise UsageError("ctx.first needs at least one wait")
        return _First(self, waits, name)

    def sleep(self, duration: timedelta, *, name: str) -> Timer:
        """Waits `duration`, counted from the first time the case reached the sleep
        named `name`. Re-runs do not push the deadline back. `name` must be unique
        within the case.

            await ctx.sleep(timedelta(days=3), name="follow-up")

        Await it to wait, or read its `fired` to go on either way: the body runs
        again when it fires."""
        self._not_in_fold("sleep")
        self._no_check("sleep")
        return Timer(self, name, None, duration)

    def sleep_until(self, when: datetime, *, name: str) -> Timer:
        """Waits until `when`, an absolute, timezone-aware time, usually taken from
        data. Unlike `sleep`, a re-run that computes a different `when` moves the
        deadline. Raises UsageError for a naive datetime.

            if ctx.sleep_until(inv.due_at + p.suspend_after, name="suspend").fired:
                ctx.maintain(suspend, Suspension(customer_id=inv.customer_id, invoice_id=ctx.key))

        Await it to wait, or read its `fired` to act once the time has passed
        without waiting. A run that waits only on timers not yet due is the
        case's decision until the earliest of them, so either way a deadline
        moved out withdraws what it guarded (see `Timer.fired` for how the two
        forms differ)."""
        self._not_in_fold("sleep")
        self._no_check("sleep")
        return Timer(self, name, when, None)

    def undo(self) -> Pending[None]:
        """Undoes this case's maintained work: every confirmed effect this case
        maintains that is not committed yet, newest confirmed first. Each undo
        is declared only once the newer ones have confirmed. Await it: it
        returns once every one has confirmed, and raises EffectFailedError (or
        another EffectError) if one does not.

            try:
                for name, booking in BOOK.items():
                    refs[name] = await ctx.maintain(booking, Booking(trip_id=t.trip_id))
            except EffectFailedError:   # also an undone booking, on a later run
                await ctx.undo()
                return ctx.end("unwound")

        An undone effect is `compensated`: awaiting it raises EffectUndoneError,
        an EffectFailedError, so a saga that undoes on failure reaches
        `ctx.undo()` again on every later run and finds nothing left to undo.
        The undo's args are `undo_args(args, result)`, by default the effect's
        own args. Raises UsageError if the app does not serve the undone
        action."""
        self._not_in_fold("undo")
        self._no_check("undo")
        return _Undo(self)

    def signal(self, name: str, *, timeout: timedelta | None = None) -> Pending[Any]:
        """Waits for the first event `name` sent to the case (`Client.send`), and
        returns its payload. With `timeout`, it raises SignalTimeoutError if no
        such event arrived by then. The deadline is fixed when the body first
        waits, and an event sent after it is ignored, so a timed-out signal stays
        timed out.

            try:
                answer = await ctx.signal("customer_reply", timeout=timedelta(days=3))
            except SignalTimeoutError:
                return "closed without reply"

        Use `events` to see every event of a name."""
        self._not_in_fold("wait for an event")
        self._no_check("wait")
        return _Signal(self, name, timeout)

    def maintain(
        self,
        action: Action[A, R],
        args: A | Mapping[str, Any],
        *,
        timeout: timedelta | None = None,
        commit_after: timedelta | None = None,
        commit_at: datetime | None = None,
        reissue: EffectError | None = None,
        on_unknown: Literal["wait", "raise"] = "wait",
    ) -> EffectHandle[R]:
        """Declares that the effect of `action` on `args` should hold for as long
        as this case declares it, and returns its handle. Nothing runs here: the
        effect waits for the gate, which admits it once it has been declared
        continuously for the action's settle window and no pause, check, budget
        or conflict holds it.

        When a later run of the case stops declaring it, or the case ends
        because its row left the cases view or `Client.stop` was called, the
        engine undoes it with the action's `undo=`. When a run declares it again
        after that, the engine does it again. Declaring the same business key
        with other args updates it: through the action's `update=` when it has
        one, else by undoing the old args and doing the new ones. When the case
        ends with `ctx.end`, the effect is committed and stays.

            await ctx.maintain(grant_access, Grant(user_id=u.id, plan=u.plan))

        `commit_after` commits the effect that long after it confirmed, and
        `commit_at` (an aware datetime) at that time. Until then it is
        maintained, and after that it stays whatever the case does.

        Await the handle for what the action body returned, validated into its
        return annotation. Awaiting raises EffectFailedError or
        EffectSupersededError if the effect ends in that state instead,
        EffectUndoneError (an EffectFailedError) if the case undid it with
        `ctx.undo`, and, with `timeout`, EffectTimeoutError if the deadline
        passes first. A handle left unawaited is fire and forget.

        Awaiting an `unknown` effect waits for an operator's decision
        (`Client.decide`) with `on_unknown="wait"`, the default: `done` returns
        the result the operator recorded, `abandon` raises EffectAbandonedError
        (an EffectFailedError), and `reissue` declares the effect's next issue in
        place of this one and gives that issue's outcome. With
        `on_unknown="raise"` it raises EffectUnknownError at once.

        The declaration follows an operator's decision on an `unknown` effect
        whether or not the handle is awaited: after `reissue` it declares the
        next issue (with `on_unknown="wait"`).

        The effect's identity is (action, args): two cases declaring equal args
        under one key share one effect. A failed effect, or one `ctx.undo`
        undid, never runs again under its ID. To declare it again, pass the
        error as `reissue=`: the effect is declared under the issue after the
        error's, with these args, which may differ from the failed effect's
        under the same business key. The failed effect yields its key to it.

        Raises UsageError if the action has no `undo=`, inside a step (a step
        decides once: use `commit`), with both `commit_after` and `commit_at`,
        with a naive `commit_at`, if the args lack a `key=` field or do not
        serialize to an object, or if `reissue` is the error of an effect of
        another action or business key, an EffectUnknownError, an
        EffectAbandonedError or an EffectSupersededError: only an operator's
        decision reissues an effect that may have written."""
        self._not_in_fold("declare an effect")
        self._no_check("declare an effect")
        _check_on_unknown(action, on_unknown)
        if action.undo is None:
            raise UsageError(f"ctx.maintain({action.name}): the action declares no undo=; use ctx.commit")
        if self._round.scope is not None and self._round.scope.split("/")[0].startswith("step:"):
            raise UsageError(f"ctx.maintain({action.name}) inside a step: a step decides once, use ctx.commit")
        if commit_after is not None and commit_at is not None:
            raise UsageError(f"ctx.maintain({action.name}): commit_after= and commit_at= exclude each other")
        if commit_at is not None and commit_at.tzinfo is None:
            raise UsageError(f"ctx.maintain({action.name}): commit_at= must be timezone-aware")
        args_obj, args_json = self._effect_args(action, args)
        key = effect_key(action.key, args_json)
        eid, issue, reissue_of = self._effect_issue(action, key, args_json, reissue, on_unknown == "wait")
        for e in self._round.effects.values():
            if e.action == action.name and e.key == key and e.effect_id != eid and e.mode == "commit":
                raise UsageError(f"ctx.maintain({action.name}): this run commits the same key with other args")
        effect = Effect(
            effect_id=eid,
            action=action.name,
            key=key,
            args=args_json,
            issue=issue,
            spend=self._budget_spend(action, args_obj, args_json),
            scope=self._round.scope,
            commit_after_ms=None if commit_after is None else ms(commit_after),
            commit_at_ms=None if commit_at is None else int(commit_at.timestamp() * 1000),
            reissue_of=reissue_of,
        )
        self._replace_reissued(reissue_of)
        prior = self._round.effects.get(eid)
        if prior is not None and prior.mode == "commit":
            effect = prior  # This run already commits it.
        self._round.effects[eid] = effect if prior is None else self._round.tagged(effect, self._round.scope)
        return EffectHandle(
            self, eid, action.name, issue, action.result_type, timeout, what="ctx.maintain", on_unknown=on_unknown
        )

    def commit(
        self,
        action: Action[A, R],
        args: A | Mapping[str, Any],
        *,
        once_per: Literal["row", "case", "key"] = "row",
        reissue: EffectError | None = None,
        timeout: timedelta | None = None,
        on_unknown: Literal["wait", "raise"] = "wait",
    ) -> EffectHandle[R]:
        """Declares an effect of `action` on `args` that happens once and is
        never taken back, and returns its handle. Until it is sent it can
        still be withdrawn: a run that stops declaring it within the action's
        settle window, or the case's row leaving before it is sent, withdraws
        it. Once sent it is a fact: no later run, departure or `Client.stop`
        undoes it. Only an operator can reverse it.

            await ctx.commit(create_po, PurchaseOrder(sku=row.sku, qty=row.reorder_qty), once_per="case")

        A commit is an obligation of (action, business key) in a scope,
        `once_per`:

        - "row" (the default): once for the row, across its stays. A row that
          returns after its grace finds the commit made and sends nothing. For
          a case started by `Client.start` or `ctx.child`, the row is the case.
        - "case": once for each stay. For work that belongs to an episode.
        - "key": once for the business key, across cases and workflows.

        The commit reads its obligation without waiting. When an effect is
        already recorded for it at this issue, the run declares that effect,
        with the args it was sent with: nothing is sent for other args, and
        the engine records a notice. The gate never admits a second effect of
        an obligation while one is in flight, confirmed or `unknown`.

        When this case maintains the same args (in this run, or confirmed by
        an earlier one), `commit` turns that effect into a committed one
        without sending anything again, and records it for the obligation.

        A commit is never redone after it was sent. A `failed` one did not
        write: pass its error as `reissue=` to declare it again under its next
        issue, with the same or other args under the same business key. An
        `unknown` one is reissued only on an operator's decision, which the
        declaration follows as `maintain` does.

        Await the handle as for `maintain`, `on_unknown` included. Raises UsageError if this run
        maintains the same key with other args, or commits it twice with
        different args, if the args lack a `key=` field or do not serialize
        to an object, if `once_per` is not one of the three, or if `reissue`
        is not the error of a `failed` effect of this action and business
        key."""
        self._not_in_fold("declare an effect")
        self._no_check("declare an effect")
        _check_on_unknown(action, on_unknown)
        _check_once_per(action, once_per)
        args_obj, args_json = self._effect_args(action, args)
        key = effect_key(action.key, args_json)
        for e in self._round.effects.values():
            if e.action != action.name or e.key != key or e.compensates is not None:
                continue
            asked = e.asked if e.asked is not None else e.args
            assert isinstance(asked, dict)  # This round declared it, through _effect_args, as an object.
            # Args that differ only in the action's detail= fields are the same effect.
            if action.identity(asked) != action.identity(args_json):
                if e.mode == "maintain":
                    raise UsageError(f"ctx.commit({action.name}): this run maintains the same key with other args")
                raise UsageError(f"ctx.commit({action.name}): committed twice in one run with different args")
        t = self._commit_target(action, key, args_json, reissue, on_unknown == "wait", once_per)
        self._replace_reissued(t.reissue_of)
        sent = t.args
        spend = self._budget_spend(action, args_obj if sent is args_json else action.decode_args(sent), sent)
        self._round.effects[t.effect_id] = Effect(
            effect_id=t.effect_id,
            action=action.name,
            key=key,
            args=sent,
            issue=t.effect_issue,
            spend=spend,
            scope=self._round.scope,
            mode="commit",
            reissue_of=t.reissue_of,
            obligation=t.obligation,
            asked=None if sent is args_json or sent == args_json else args_json,
        )
        return EffectHandle(
            self,
            t.effect_id,
            action.name,
            t.issue,
            action.result_type,
            timeout,
            what="ctx.commit",
            on_unknown=on_unknown,
        )

    def standing(self) -> Standing:
        """What this case last decided: the output of its newest done run, and the effects that run
        declared in the body, each with the state it has reached. Empty for a case with no done
        run yet.

            held = ctx.standing().of(hold)
            if held and held[0].happened: ...

        A body is a function of what it reads, and this lets it read its own last decision: to
        keep it (`keep`), or to see what a new decision would take back (`retracting`). Effects
        declared in a step or iteration belong to that scope and are not listed.

        Reading it re-runs the body when the decision or an effect's state changes. Such a run
        replays recorded answers and decides the same, so it settles after one more run."""
        self._not_in_fold("read what stands")
        self._no_check("read what stands")
        val = self._round.probe([standing_key(self.workflow.name, self.case_id)])[0]
        if val is ABSENT:
            return Standing()
        effects = []
        for e in val.get("effects") or []:
            action = self._actions.get(e["action"])
            args = e["args"] if action is None else action.decode_args(e["args"])
            effects.append(
                StandingEffect(
                    e["action"], e["key"], args, e.get("mode") or "maintain", e.get("state"), e["effect_id"], e
                )
            )
        return Standing(val.get("output"), tuple(effects))

    @property
    def views(self) -> tuple[View[Any], ...]:
        """The views the app registers, which are the views a body may read."""
        return tuple(self._views)

    def outcome(
        self,
        action: Action[A, R],
        args: A | Mapping[str, Any],
        *,
        reissue: EffectError | None = None,
        once_per: Literal["row", "case", "key"] | None = None,
    ) -> EffectOutcome | None:
        """What became of the effect `ctx.maintain(action, args, reissue=reissue)` would declare, or with
        `once_per`, the one `ctx.commit(action, args, reissue=reissue, once_per=once_per)` would. It
        declares nothing and does not wait: None while the effect has no final state, or is `unknown`
        with no operator's decision. The body runs again when the outcome appears.

            sent = ctx.outcome(email, mail, once_per="row")
            if sent is None:
                decision = await ctx.approval("send", show=mail, queue="ap")
            elif sent.stored_failure:
                ctx.commit(email, mail, reissue=sent.error)

        The declaration and this read share one resolution of the effect ID and issue, so they name
        one effect: after an issue the engine undid, the next one, and after an operator's `reissue`,
        the next issue. An `unknown` effect taken as `done` is `EffectOutcome("unknown", result=...)`,
        and an abandoned one carries EffectAbandonedError. Raises UsageError as the declaration would
        for its `reissue`, and without `once_per` for an action with no `undo=`."""
        self._not_in_fold("read an outcome")
        _, args_json = self._effect_args(action, args)
        key = effect_key(action.key, args_json)
        if once_per is None:
            if action.undo is None:
                raise UsageError(
                    f"ctx.outcome({action.name}): the action declares no undo=, so it is only committed; pass once_per="
                )
            eid, issue, _ = self._effect_issue(action, key, args_json, reissue, True)
        else:
            _check_once_per(action, once_per)
            t = self._commit_target(action, key, args_json, reissue, True, once_per)
            eid, issue = t.effect_id, t.issue
        return self._outcome_from(eid, issue, action.result_type, action.name, key)

    def retracting(self) -> tuple[StandingEffect, ...]:
        """The maintained effects that stand and that this run has not declared: what the engine
        undoes if the run returns as it is. Call it after declaring what the run wants.

            dropped = [e for e in ctx.retracting() if e.happened]
            if dropped:
                d = await ctx.approval("release", show=[e.args for e in dropped], queue="ap")
                if d.outcome != "approved":
                    ctx.keep(dropped)

        An effect counts as declared when the run declares its action and business key, with any
        args: a change of args is an update, not a retraction. While the body waits, here on the
        approval, the run is pending and everything that stands is held as it is."""
        self._not_in_fold("read what stands")
        declared = {(e.action, e.key) for e in self._round.effects.values() if e.compensates is None}
        standing = self.standing().effects
        return tuple(e for e in standing if e.mode == "maintain" and (e.action, e.key) not in declared)

    def keep(self, effects: Sequence[StandingEffect] | None = None) -> Standing:
        """Declares standing effects again, as they stand, and returns what stands. With no argument
        it keeps every standing effect: the run makes no new decision.

            return ctx.keep().output      # decide nothing: what stood stands, and so does the outcome

        An effect is declared with the args it was sent with, or as the newest done run declared it
        if it has not been sent. One whose action and business key this run already declared is
        left to the run's own declaration. One that failed or was undone is not kept: it never runs
        again under its ID, and declaring it again would only hide that. Raises UsageError inside a
        step or an iteration: what stands is the body's."""
        self._not_in_fold("declare an effect")
        self._no_check("declare an effect")
        if self._round.scope is not None:
            raise UsageError("ctx.keep runs only in a workflow body: a step or an iteration has nothing standing")
        standing = self.standing()
        declared = {(e.action, e.key) for e in self._round.effects.values() if e.compensates is None}
        for e in standing.effects if effects is None else effects:
            if (e.action, e.key) in declared or e.state in ("failed", "compensated"):
                continue
            d = e._declared
            self._round.effects[e.effect_id] = Effect(
                effect_id=e.effect_id,
                action=e.action,
                key=e.key,
                args=d["args"],
                issue=d.get("issue") or 0,
                spend=[Spend.model_validate(s) for s in d.get("spend") or []],
                mode=e.mode,
                commit_after_ms=d.get("commit_after_ms"),
                commit_at_ms=d.get("commit_at_ms"),
                obligation=d.get("obligation"),
            )
        return standing

    @overload
    def end(self) -> None: ...
    @overload
    def end(self, value: T) -> T: ...
    def end(self, value: Any = None) -> Any:
        """Ends the case: return what this returns from the body.

            return ctx.end("refunded")

        It returns an `End` marker that the body must return as it is. It is typed
        as `value`, so a body annotated with its case's output type checks that
        the value it ends with is one.

        Ending keeps nothing by itself: a run that returns `ctx.end` while it
        maintains an effect in the body fails with UsageError. Commit what
        stays with `ctx.commit(action, args)`, which turns a maintained effect
        into a committed one without sending it again, and stop declaring what
        goes, which the engine withdraws or undoes. A run that sleeps before it
        ends is a timed wait, accepted while it sleeps, and the check applies to
        the later run that returns `ctx.end`. `value` is the case's result, which
        `Client.result` and a parent's `ctx.child` read. A body that returns
        without `end` keeps its case live: its return value is the case's
        current outcome, and the body re-runs when something it read changes.

        Raises UsageError inside a step, an iteration, a check or an undo."""
        self._not_in_fold("end the case")
        if self._round.scope is not None or not self.workflow.seals:
            raise UsageError("ctx.end runs only in a workflow body, not in a step, an iteration, a check or an undo")
        return End(value)

    def _reissue_unknown(self, handle: EffectHandle[R]) -> EffectHandle[R]:
        """Declares, in place of the `unknown` effect `handle` names, its next issue with `reissue_of` naming
        it: the effect an operator chose to send again. The `unknown` effect yields its key to it. Returns
        the new effect's handle, awaited."""
        prior = self._round.effects.pop(handle.effect_id, None)
        if prior is None:
            raise UsageError(f"effect {handle.effect_id} was not declared in this run")
        issue = handle.issue + 1
        eid = self._id_of(prior)(issue)
        args = prior.args if prior.asked is None else prior.asked  # The next issue is sent with what was asked.
        self._round.effects[eid] = prior.model_copy(
            update={"effect_id": eid, "issue": issue, "reissue_of": prior.effect_id, "args": args, "asked": None}
        )
        h: EffectHandle[R] = EffectHandle(
            self,
            eid,
            prior.action,
            issue,
            handle.result_type,
            handle.timeout,
            what=handle._what,
            on_unknown=handle.on_unknown,
        )
        h._awaited = True
        return h

    def _declare(self, action: Action[A, R], args: A | Mapping[str, Any], *, compensates: str) -> EffectHandle[R]:
        """Declares the effect that undoes the effect `compensates`. When it
        confirms, that effect becomes `compensated` and frees its key."""
        args_obj, args_json = self._effect_args(action, args)
        key = effect_key(action.key, args_json, compensates)
        eid, issue = effect_id(action.name, key, action.identity(args_json), 0), 0
        self._round.effects[eid] = Effect(
            effect_id=eid,
            action=action.name,
            key=key,
            args=args_json,
            issue=issue,
            spend=self._budget_spend(action, args_obj, args_json),
            compensates=compensates,
            scope=self._round.scope,
            mode="commit",
        )
        return EffectHandle(self, eid, action.name, issue, action.result_type, None, what="undo")

    def log(self, msg: str, *, level: LogLevel = "info", **fields: Any) -> None:
        """Records a log line with structured `fields`. It is kept once per recorded
        run, not once per round or replay, so it is safe to log from replayed code."""
        self._round.logs.append(LogEntry(level=level, msg=msg, fields=to_json(fields)))

    # Private helpers of the methods above.

    def _no_check(self, what: str) -> None:
        if self.workflow.is_check:
            raise UsageError(f"a check may only read; it cannot {what}")

    def _not_in_fold(self, what: str) -> None:
        if self._round.replay:
            name, index = self._round.replay[-1]
            raise UsageError(
                f"transition {index} of ctx.fold({name!r}) cannot {what}: a transition reads, observes, asks "
                f"for approval and folds. Return what it decided as state, and act on it where the fold is awaited"
            )

    def _claim(self, kind: str, name: str) -> None:
        """Checks that a `ctx.each` or `ctx.loop` named `name` may start here, once per run."""
        if self._round.scope is not None or self.workflow.is_check or not self.workflow.seals:
            raise UsageError(
                f"ctx.{kind} runs only in a workflow body, not in a step, an iteration, a check or a handler"
            )
        if (kind, name) in self._round.loops:
            raise UsageError(f"ctx.{kind}({name!r}) reached twice in one run; give each loop its own name")
        self._round.loops.add((kind, name))

    def _row_keys(self, view: View[Any], key: Any, fields: Sequence[str]) -> list[str]:
        return [row_key(view.relation, row_id_text(key), f) for f in fields]

    def _effect_args(self, action: Action[A, Any], args: A | Mapping[str, Any]) -> tuple[A, dict[str, Any]]:
        """Validate arguments and retain key fields in their identity encoding."""
        tp = action.args_type
        args_obj = args if inspect.isclass(tp) and isinstance(args, tp) else action.decode_args(to_identity_json(args))
        args_json = to_identity_json(args_obj, keep=action.key)
        if not isinstance(args_json, dict):
            raise UsageError(f"{action.name}: args must serialize to an object")
        missing = [f for f in action.key if f not in args_json]
        if missing:
            raise UsageError(f"{action.name}: args lack key fields {missing}")
        return args_obj, args_json

    def _reissue_start(
        self, action: Action[Any, Any], key: str, reissue: EffectError | None, *, commit: bool
    ) -> tuple[int, str | None]:
        """The first issue a declaration with `reissue=` may take, and the effect it reissues. Raises
        UsageError for an error `reissue=` does not take."""
        if reissue is None:
            return 0, None
        if isinstance(reissue, (EffectUnknownError, EffectAbandonedError, EffectSupersededError)):
            raise UsageError(
                f"{action.name}: reissue= takes a failed or undone effect, not an {type(reissue).__name__}: "
                f"only an operator reissues it (Client.decide): it may have written, and a superseded "
                f"one never ran"
            )
        if commit and isinstance(reissue, EffectUndoneError):
            raise UsageError(f"{action.name}: ctx.commit takes reissue= for a failed effect only")
        if not isinstance(reissue, EffectFailedError):
            raise UsageError(f"{action.name}: reissue= takes an EffectFailedError, not {type(reissue).__name__}")
        if reissue.action is not None and (reissue.action, reissue.key) != (action.name, key):
            raise UsageError(
                f"{action.name}: reissue= is the error of effect {reissue.effect_id} of {reissue.action} "
                f"{reissue.key}, not of this action and business key"
            )
        return reissue.issue + 1, reissue.effect_id

    def _resolve_issue(
        self, id_of: Callable[[int], str], issue: int, reissue_of: str | None, *, maintained: bool, follow: bool
    ) -> tuple[str, int, str | None]:
        """The effect a declaration names, from `issue` on: past an issue the engine undid by itself (a
        maintained effect only), and past an `unknown` issue an operator chose to reissue (with
        `follow`), which the next issue then names in `reissue_of`.

        In the body, the declaration reads each issue's `released:` key, and no outcome: an issue an undo
        case or an update compensated is skipped (the case declares the effect again, so the engine does it
        again), and so is an issue an operator chose to reissue. An issue undone at the case's own request
        (`ctx.undo`) stays undone. In a step or iteration, compensated issues are skipped only up to its
        generation, read from their outcomes: a scope run afresh after an automatic undo redoes what was
        undone. A key the snapshot lacks is deferred, and the issue reached so far is named until the round
        learns it."""
        rnd = self._round
        if rnd.scope is None:
            return self._released_issue(id_of, issue, reissue_of, maintained=maintained, follow=follow)
        eid = id_of(issue)
        while issue < rnd.generation:
            outcome = rnd.get(outcome_key(eid))
            if outcome is ABSENT or outcome.get("state") != "compensated" or not maintained:
                break
            issue += 1
            eid = id_of(issue)
        return eid, issue, reissue_of

    def _released_issue(
        self, id_of: Callable[[int], str], issue: int, reissue_of: str | None, *, maintained: bool, follow: bool
    ) -> tuple[str, int, str | None]:
        """`_resolve_issue` in the body: past each issue whose `released:` key says the engine undid or
        updated it (a maintained effect only), or that an operator chose to reissue (with `follow`). It
        reads no outcome, so an outcome of the effect runs the body again only where the body reads it."""
        rnd = self._round
        eid = id_of(issue)
        while True:
            key = released_key(eid)
            if not rnd.knows(key):
                rnd.defer(key)
                break
            released = rnd.get(key)
            by = None if released is ABSENT else released.get("by")
            if by in ("undo", "update") and maintained:
                issue += 1
            elif by == "decision" and follow:
                reissue_of = eid
                issue += 1
            else:
                break
            eid = id_of(issue)
        return eid, issue, reissue_of

    def _effect_issue(
        self,
        action: Action[Any, Any],
        key: str,
        args_json: dict[str, Any],
        reissue: EffectError | None,
        follow: bool,
    ) -> tuple[str, int, str | None]:
        """The ID, issue and `reissue_of` of the maintained effect of `action` on these args: one past
        `reissue`, else the first issue, then past what `_resolve_issue` skips."""
        ident = action.identity(args_json)  # The ID leaves the action's detail= fields out.
        start, reissue_of = self._reissue_start(action, key, reissue, commit=False)
        return self._resolve_issue(
            lambda i: effect_id(action.name, key, ident, i), start, reissue_of, maintained=True, follow=follow
        )

    def _commit_target(
        self,
        action: Action[Any, Any],
        key: str,
        args_json: dict[str, Any],
        reissue: EffectError | None,
        follow: bool,
        once_per: str,
    ) -> _CommitTarget:
        """The effect `ctx.commit` declares, for its obligation and issue: the effect recorded for that issue
        (`obligation:`), with the args it was sent with; else at issue 0, a maintained effect with the same
        identity that this run declares or an earlier run made happen, which it converts; else the
        obligation's own effect for the issue. The issue is 0, or one past `reissue`, then past an
        `unknown` issue an operator chose to reissue (with `follow`)."""
        wf = self.workflow.name
        obligation = obligation_id(action.name, key, obligation_scope(once_per, wf, self.key, self.case_id))
        entries = self._obligation_entries(obligation)
        start, reissue_of = self._reissue_start(action, key, reissue, commit=True)
        if reissue is None and 0 not in entries and action.undo is not None:
            # Only an action with an undo can be maintained, so only its commit can convert one.
            eid, issue, rof = self._effect_issue(action, key, args_json, None, follow)
            convert = eid in self._round.effects
            if not convert and self._round.scope is None:
                # A maintained effect an earlier run made happen keeps its ID. The outcome is read here, as a
                # premise of the run: whether it converts depends on it.
                okey = outcome_key(eid)
                if not self._round.knows(okey):
                    self._round.defer(okey)
                outcome: Any = self._round.get(okey) if self._round.knows(okey) else ABSENT
                convert = outcome is not ABSENT and outcome.get("state") == "confirmed"
            if convert:
                return _CommitTarget(eid, 0, issue, args_json, rof, obligation)

        def id_of(i: int) -> str:
            entry = entries.get(i)
            return commit_effect_id(obligation, i) if entry is None else entry["effect_id"]

        eid, issue, reissue_of = self._resolve_issue(id_of, start, reissue_of, maintained=False, follow=follow)
        entry = entries.get(issue)
        if entry is not None and entry["effect_id"] == eid:
            effect_issue = entry.get("effect_issue")
            return _CommitTarget(
                eid, issue, issue if effect_issue is None else effect_issue, entry["args"], reissue_of, obligation
            )
        return _CommitTarget(eid, issue, issue, args_json, reissue_of, obligation)

    def _obligation_entries(self, obligation: str) -> dict[int, dict[str, Any]]:
        """The effects recorded for `obligation`, by issue. Read without waiting: in the body, a key the
        snapshot lacks is deferred and counts as none for now."""
        k = obligation_key(obligation)
        if self._round.scope is None and not self._round.knows(k):
            self._round.defer(k)
            return {}
        val = self._round.get(k)
        return {} if val is ABSENT else {e["issue"]: e for e in val}

    def _replace_reissued(self, reissue_of: str | None) -> None:
        """Drops the effect a reissue reissues from this run's declarations: the reissue takes its place,
        so the two are not two versions of one key."""
        if reissue_of is not None:
            self._round.effects.pop(reissue_of, None)

    def _id_of(self, e: Effect) -> Callable[[int], str]:
        """The ID of each issue of the declared effect `e`: its obligation's commit, or its content."""
        if e.mode == "commit" and e.obligation is not None:
            obligation = e.obligation
            return lambda i: commit_effect_id(obligation, i)
        action = self._actions.get(e.action)
        assert isinstance(e.args, dict)  # Declared through _effect_args.
        ident = e.args if action is None else action.identity(e.args)
        return lambda i: effect_id(e.action, e.key, ident, i)

    def _outcome_from(
        self, eid: str, issue: int, result_type: Any, action: str | None = None, key: str | None = None
    ) -> EffectOutcome | None:
        """The outcome of effect `eid` at `issue`, read without waiting, following an operator's decision
        on an `unknown` effect: None while undecided, the next issue's outcome after `reissue`."""
        rnd = self._round
        while True:
            val = rnd.probe([outcome_key(eid)])[0]
            if val is ABSENT:
                return None
            if val.get("state") != "unknown":
                return effect_outcome(val, eid, issue, result_type, action=action, key=key)
            d = rnd.probe([decision_key(eid)])[0]
            if d is ABSENT:
                return None
            if d.get("choice") != "reissue":
                return decided_outcome(d, eid, issue, result_type, action=action, key=key)
            e = rnd.effects.get(eid)
            if e is None:
                return None  # Declared elsewhere: its next issue is named by the declaration that follows it.
            issue, eid = issue + 1, self._id_of(e)(issue + 1)

    @staticmethod
    def _budget_spend(action: Action[A, Any], args_obj: A, args_json: dict[str, Any]) -> list[Spend]:
        """What an effect of `action` with these args spends against each of its budgets."""
        spend = []
        for name, b in action.budgets:
            value = None
            if b.value is not None:
                value = float(b.value(args_obj))
                if not math.isfinite(value):
                    raise UsageError(f"{action.name}: budget {name} value has no JSON form (NaN or Infinity): {value}")
            try:
                part = budget_part(b.per, args_json)
            except KeyError as e:
                raise UsageError(f"{action.name}: budget {name} per field {e} is not in the args") from None
            spend.append(Spend(budget=name, part=part, value=value))
        return spend


@dataclass(frozen=True)
class _CommitTarget:
    """The effect a commit declares: its ID, its issue for the obligation, its own issue (which its ID
    was computed with), the args to declare, the effect it reissues, and the obligation."""

    effect_id: str
    issue: int
    effect_issue: int
    args: Any
    reissue_of: str | None
    obligation: str


def _check_once_per(action: Action[Any, Any], once_per: str) -> None:
    if once_per not in ("row", "case", "key"):
        raise UsageError(f"{action.name}: once_per= is 'row', 'case' or 'key', not {once_per!r}")


def _check_on_unknown(action: Action[Any, Any], on_unknown: str) -> None:
    if on_unknown not in ("wait", "raise"):
        raise UsageError(f"{action.name}: on_unknown= is 'wait' or 'raise', not {on_unknown!r}")
