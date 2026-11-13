"""The `ctx` API: everything a workflow body can do.

A body runs from the top every round, and every ctx read or await looks one key
up in the snapshot the runtime sent with the invocation:

- present: the value is returned at once.
- absent: the body waits. The run is recorded as `pending`, and the body re-runs
  when the key appears.
- unknown: the round ends with status `needs`, the runtime fetches the key, and
  the body runs again from the top.

So a body must be a function of what it reads through ctx: no I/O, wall clock or
randomness of its own (use `ctx.now`). Everything it reads or declares (calls,
approvals, effects, children, logs) is recorded as the run's emission, and a
change to anything it read re-runs it.

Wait resolution lives in `_pending`, checkpointed iteration in `_loops`, and
scope identities and coroutine execution in `_replay`. This module assembles
those operations behind the public context methods.
"""

from __future__ import annotations

import inspect
import math
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, TypeVar, overload

from mz_agents.protocol.identity import (
    effect_id,
    effect_key,
)
from mz_agents.protocol.keys import (
    after_key,
    child_race_name,
    child_result_key,
    outcome_key,
    race_key,
    row_id_text,
    row_key,
)
from mz_agents.protocol.models import (
    Approval,
    Call,
    Child,
    Effect,
    InvokeRequest,
    LogEntry,
    ModelCallRequest,
    Read,
    ScopeDone,
    ToolCallRequest,
)
from mz_agents.sdk._loops import Each, Events, Loop
from mz_agents.sdk._pending import (
    Decision,
    EffectHandle,
    Pending,
    _All,
    _Approval,
    _Call,
    _Child,
    _First,
    _Signal,
    _Sleep,
    _Step,
    _timed_out,
    _Undo,
    _Until,
)
from mz_agents.sdk._replay import _ABSENT, _common_scope, ms_of
from mz_agents.sdk.errors import (
    ChildTimeoutError,
    EffectFailedError,
    ModelError,
    NeedKeys,
    Suspend,
    ToolError,
    UsageError,
)
from mz_agents.sdk.jsonable import from_json, json_schema, normalize_world, to_identity_json, to_json
from mz_agents.sdk.timescale import ms

if TYPE_CHECKING:
    from mz_agents.sdk.declarations import Action, StepFn, Tool, View, Workflow

A = TypeVar("A")
R = TypeVar("R")
T = TypeVar("T")
T1 = TypeVar("T1")
T2 = TypeVar("T2")
T3 = TypeVar("T3")
T4 = TypeVar("T4")

S = TypeVar("S")
LogLevel = Literal["debug", "info", "warning", "error"]


def model_request(
    prompt: str | list[Any],
    *,
    output: Any = None,
    model: str = "default",
    model_version: str,
    params: dict[str, Any] | None = None,
    salt: str | None = None,
) -> ModelCallRequest:
    """The request `ctx.model` records. A string prompt is one user message."""
    messages: list[Any] = [{"role": "user", "content": prompt}] if isinstance(prompt, str) else to_identity_json(prompt)
    return ModelCallRequest(
        kind="model",
        model=model,
        model_version=model_version,
        messages=messages,
        output_schema=json_schema(output) or None,
        params=to_identity_json(params or {}),
        salt=salt,
    )


def _partial(model: Any, data: dict[str, Any]) -> Any:
    """An instance of `model` holding only the fields in `data`, each validated
    against its annotation. Every other field raises AttributeError."""
    vals = {f: from_json(model.model_fields[f].annotation, v) for f, v in data.items()}
    inst = model.model_construct(_fields_set=set(vals), **vals)
    for f in model.model_fields:
        if f not in vals:
            inst.__dict__.pop(f, None)
    return inst


class Ctx:
    """What a body can do. The runtime passes one to every body: `async def body(ctx, input)`.

    key       the case ID.
    now       the snapshot's time, an aware UTC datetime. Use it instead of the
              wall clock: it is the same on every replay of one round.
    reason    why the body is running (for example "new case" or "read row:...").
              For logs only. A body must not branch on it.
    workflow  the Workflow being run.

    Reads (`read`, `case`, `events`) return at once. Calls, approvals, children
    and sleeps return a Pending to await. `act` declares an effect at once and
    returns a handle to await for its result, or to leave as fire and forget. A
    check (`@action.hold_while`) may only read: anything else raises UsageError.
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
        self.key: str = request.case_id
        self.reason: str = request.reason
        self.now: datetime = datetime.fromtimestamp(request.read_at / 1000, tz=UTC)
        self._read_at = request.read_at
        self._values = request.snapshot.values
        self._absent = set(request.snapshot.absent)
        self._timers = request.timers
        self._models = request.models
        self._allowed_children = set(allowed_children)
        self._reads: dict[str, Read] = {}
        self._calls: dict[str, Call] = {}
        self._approvals: dict[str, Approval] = {}
        self._effects: dict[str, Effect] = {}
        self._children: dict[tuple[str, str], Child] = {}
        self._logs: list[LogEntry] = []
        self._pending: list[Pending[Any]] = []
        self._scopes_done: dict[str, ScopeDone] = {}
        self._loops: set[tuple[str, str]] = set()  # The (kind, name) of every ctx.each and ctx.loop reached.
        self._firsts: set[str] = set()  # The scope of every ctx.first run in this run.
        self._input_json: Any = None
        # The step or iteration the body is in, as a scope path, and the stack of the ones it is nested in.
        self._scope: str | None = None
        self._stack: list[tuple[str | None, int]] = []
        # Whether a `keep_open` timer has not fired: a done run then does not
        # finish its case.
        self._open = False
        # How many times an automatic undo voided the step or iteration the body is in, or one it runs
        # under. Effects it declares may take up to this many issues past their compensated ones.
        self._generation = 0

    def _knows(self, key: str) -> bool:
        return key in self._values or key in self._absent

    def _note(self, key: str, fire_at: int | None = None, ref: str | None = None, scope: Any = _ABSENT) -> None:
        """Records a read of `key` in `scope`, by default the scope the body is in. A key read in
        several scopes is recorded in the innermost scope that contains them all."""
        scope = self._scope if scope is _ABSENT else scope
        prior = self._reads.get(key)
        if prior is None:
            self._reads[key] = Read(key=key, fire_at=fire_at, ref=ref, scope=scope)
        elif prior.scope != scope and (common := _common_scope(prior.scope, scope)) != prior.scope:
            self._reads[key] = prior.model_copy(update={"scope": common})

    def _probe(self, keys: Sequence[str]) -> list[Any]:
        """Values of `keys` (or _ABSENT), recording each read. Raises NeedKeys
        naming every key the snapshot does not know."""
        unknown = [k for k in keys if not self._knows(k)]
        if unknown:
            raise NeedKeys(unknown)
        for k in keys:
            self._note(k)
        return [self._values.get(k, _ABSENT) for k in keys]

    def _get(self, key: str, *, fire_at: int | None = None, ref: str | None = None, scope: Any = _ABSENT) -> Any:
        if not self._knows(key):
            raise NeedKeys([key])
        self._note(key, fire_at, ref, scope)
        return self._values.get(key, _ABSENT)

    def _inner(self, segment: str) -> str:
        """The scope `segment` names inside the scope the body is in."""
        return segment if self._scope is None else f"{self._scope}/{segment}"

    def _local(self, name: str) -> str:
        """A timer, race or approval name, qualified by the scope the body is in, so that steps and
        iterations never share one."""
        return name if self._scope is None else f"{self._scope}/{name}"

    def _enter(self, scope: str, generation: int) -> None:
        self._stack.append((self._scope, self._generation))
        self._scope, self._generation = scope, self._generation + generation

    def _leave(self) -> None:
        self._scope, self._generation = self._stack.pop()

    def _in_scope(self, scope: str, generation: int, run: Callable[[], Any]) -> Any:
        """Runs `run()` in `scope`, a step reached at `generation`, and returns what it returns."""
        self._enter(scope, generation)
        try:
            return run()
        finally:
            self._leave()

    def _tagged(self, prior: Any, scope: str | None) -> Any:
        """`prior`, a recorded effect or child, moved to the innermost scope that contains its scope and
        `scope`."""
        common = _common_scope(prior.scope, scope)
        return prior if common == prior.scope else prior.model_copy(update={"scope": common})

    def _await_child(
        self, workflow: str, case_id: str, inp: Any, timeout: timedelta | None, retain_ms: int | None
    ) -> Any:
        """Declares the child (workflow, case_id) with `inp`, its result kept `retain_ms` after it seals,
        and returns its `result:case:` value. Suspends while it is absent, and raises
        ChildTimeoutError once `timeout` passes first. Declared twice in one run, the child keeps the
        longer retention, and no expiry when either has none."""
        prior = self._children.get((workflow, case_id))
        if prior is not None and prior.input != inp:
            raise UsageError(f"child {workflow}/{case_id} started twice with different input")
        if prior is None:
            child = Child(workflow=workflow, case_id=case_id, input=inp, retain_ms=retain_ms, scope=self._scope)
        else:
            child = self._tagged(prior, self._scope)
            kept = None if prior.retain_ms is None or retain_ms is None else max(prior.retain_ms, retain_ms)
            if kept != child.retain_ms:
                child = child.model_copy(update={"retain_ms": kept})
        self._children[(workflow, case_id)] = child
        key = child_result_key(workflow, case_id)
        awaited, val = self._lookup_result(key, timeout, race=self._local(child_race_name(workflow, case_id)))
        if timeout is not None and _timed_out(val):
            raise ChildTimeoutError(workflow, case_id, timeout)
        if val is _ABSENT:
            raise Suspend([awaited])
        return val

    def _compensated(self, eid: str) -> bool:
        val = self._get(outcome_key(eid))
        return val is not _ABSENT and val.get("state") == "compensated"

    def _race_key(self, name: str) -> str:
        return race_key(self.workflow.name, self.key, name)

    def _row_keys(self, view: View[Any], key: Any, fields: Sequence[str]) -> list[str]:
        row_id = None if view.key is None else row_id_text(key)
        return [row_key(view.relation, row_id, f) for f in fields]

    def _get_race(self, name: str, ref: str, timeout: timedelta) -> Any:
        key = self._race_key(name)
        fire_at = self._timers.get(key, self._read_at + ms(timeout))
        return self._get(key, fire_at=fire_at, ref=ref)

    def _lookup_result(self, key: str, timeout: timedelta | None, *, race: str) -> tuple[str, Any]:
        """Read a result directly or through a deadline race, returning the key to wait on.

        The caller interprets timeouts and decides what to emit for an absent result.
        """
        if timeout is None:
            return key, self._get(key)
        return self._race_key(race), self._get_race(race, key, timeout)

    def _unawaited(self) -> list[Pending[Any]]:
        return [p for p in self._pending if p._must_await and not p._awaited]

    def read(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T | None:
        """Reads one row of `view` as of `ctx.now`, as an instance of the view's row
        model. Returns None if there is no such row.

        Pass the row's key, or no key for a single-row view (`key=None`). Only the
        fields read are premises: a change to another column of the row does not
        re-run the body. With `fields`, only those are read, and the instance
        holds only them: reading another raises AttributeError.

            order = ctx.read(orders, ticket.order_id)
            policy = ctx.read(refund_policy, fields=("auto_limit_cents",))

        Raises UsageError if the view is not registered on the endpoint
        (`Endpoint(views=...)`), a field is not a field of its row model, or the
        key is missing or superfluous."""
        if view not in self._views:
            raise UsageError(
                f"view {view.relation} ({view.row.__name__}) is not registered on the endpoint; "
                f"pass it to Endpoint(views=...)"
            )
        if view.key is None:
            if key is not None:
                raise UsageError(f"{view.relation} is a single-row view; read it without a key")
            row_id = None
        else:
            if key is None:
                raise UsageError(f"{view.relation} is keyed by {view.key}; pass a key")
            row_id = row_id_text(key)
        columns = view.columns
        fields = columns if fields is None else tuple(fields)
        undeclared = [f for f in fields if f not in columns]
        if undeclared:
            raise UsageError(f"{view.relation}: {undeclared} are not fields of {view.row.__name__} {list(columns)}")
        vals = self._probe([row_key(view.relation, row_id, f) for f in fields])
        if all(v is _ABSENT for v in vals):
            return None
        data = {f: (None if v is _ABSENT else normalize_world(v)) for f, v in zip(fields, vals, strict=True)}
        if set(fields) == set(columns):
            return from_json(view.row, data)
        return _partial(view.row, data)

    def get(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T:
        """Reads like `read`, but waits while the row is absent: the run is
        recorded as pending, and the body re-runs once the row appears.

            order = ctx.get(orders, ticket.order_id)
        """
        row = self.read(view, key, fields=fields)
        if row is None:
            raise Suspend(self._row_keys(view, key, view.columns if fields is None else fields))
        return row

    def events(self, name: str) -> Events:
        """The payloads of every event of this name sent to the case, oldest first,
        as a read-only sequence that is empty if there are none. A new event
        re-runs the body, which sees the whole sequence again: derive state from
        all of it rather than "the latest" one. The events are read when the
        sequence is first used. Events are sent with `Client.send`.

            if not ctx.events("closed"):
                ctx.keep_open(IDLE)

        `ctx.each` over it reads only the events its sealed iterations have
        not consumed, so a run of a long conversation reads no more than a run
        of a short one."""
        return Events(self, name)

    def _no_check(self, what: str) -> None:
        if self.workflow.is_check:
            raise UsageError(f"a check may only read; it cannot {what}")

    @overload
    def model(
        self,
        prompt: str | list[Any],
        *,
        output: None = None,
        model: str = "default",
        params: dict[str, Any] | None = None,
        salt: str | None = None,
        key: str | None = None,
    ) -> Pending[str]: ...

    @overload
    def model(
        self,
        prompt: str | list[Any],
        *,
        output: type[T],
        model: str = "default",
        params: dict[str, Any] | None = None,
        salt: str | None = None,
        key: str | None = None,
    ) -> Pending[T]: ...

    @overload
    def model(
        self,
        prompt: str | list[Any],
        *,
        output: Any,
        model: str = "default",
        params: dict[str, Any] | None = None,
        salt: str | None = None,
        key: str | None = None,
    ) -> Pending[Any]: ...

    def model(
        self,
        prompt: str | list[Any],
        *,
        output: Any = None,
        model: str = "default",
        params: dict[str, Any] | None = None,
        salt: str | None = None,
        key: str | None = None,
    ) -> Pending[Any]:
        """Asks a model. Await it for the answer: text, or with `output=Type` the
        answer validated into Type (the runtime checks it against Type's JSON
        schema).

        `prompt` is a string (one user message) or a list of chat messages.
        `model` is an alias the runtime configures. The call is memoized by its
        full content (alias and its version, messages, output schema, params,
        salt) within the case: a replay, or a later run of the case asking the
        same thing, gets the recorded answer without calling the model. So put in
        the prompt only what the answer should depend on. Identical requests
        share one answer, so pass a distinct `salt` for deliberate repeats:

            votes = await ctx.all(*(ctx.model(p, output=Vote, salt=f"vote-{i}") for i in range(3)))

        With `key`, the call is identified by its key within the case instead
        of by its content: it is asked once, and its answer is fixed even when a
        later run builds a different prompt. Awaiting a keyed call whose
        recorded request differs from this one raises StepInputChangedError, so
        a changed prompt is never silently answered by the old one.

            summary = await ctx.model(summary_prompt(history), key="summary")

        Awaiting raises ModelError if the recorded answer is an error (for
        example, it did not match the schema). Raises UsageError if the alias is
        not configured on the runtime."""
        self._no_check("call a model")
        version = self._models.get(model)
        if version is None:
            raise UsageError(f"model alias {model!r} is not configured on the runtime (have {sorted(self._models)})")
        req = model_request(prompt, output=output, model=model, model_version=version, params=params, salt=salt)
        return _Call(self, "ctx.model", req, output, ModelError, key)

    def tool(
        self, tool: Tool[..., T], *args: Any, fresh_for: timedelta | None = None, timeout: timedelta | None = None
    ) -> Pending[T]:
        """Calls a declared tool with positional `args`. Await it for the result,
        validated into the tool's return annotation.

        The call is memoized within the case by (tool, version, args): the body
        runs in the endpoint only when no answer is recorded, and replays get the
        recorded one. Without `fresh_for` the answer is kept for the life of the
        case. With it, the answer expires after `fresh_for` and is fetched again,
        and a different answer re-runs the body:

            tracking = await ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10))

        Awaiting raises ToolError if the recorded answer is an error (the body
        raised PermanentError, or failed on every retry). With `timeout`, it
        raises ToolTimeoutError (a ToolError) if no answer is recorded by then.
        The deadline is fixed when the body first awaits the call, and an
        answer recorded after it is ignored."""
        self._no_check("call a tool")
        req = ToolCallRequest(
            kind="tool",
            tool=tool.name,
            version=tool.version,
            args=[to_identity_json(a) for a in args],
            fresh_for_ms=None if fresh_for is None else ms(fresh_for),
        )
        return _Call(self, f"ctx.tool({tool.name})", req, tool.result_type, ToolError, timeout=timeout)

    def approval(
        self,
        name: str,
        *,
        show: Any,
        material: Sequence[str] | None = None,
        queue: str = "default",
        timeout: timedelta | None = None,
    ) -> Pending[Decision]:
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
        return _Approval(self, name, show, material, queue, timeout)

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
        child's result: what its body returned,
        validated into `output`.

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
        other workflow of the endpoint), or awaiting raises UsageError. It also
        raises UsageError if one run starts the same child twice with different
        input."""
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
                reply = await ctx.model(prompt(it.state, it.item))
                ctx.act(send, Message(id=f"{ctx.key}/{it.index}", text=reply))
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
        self._claim("each", name)
        return Each(self, name, items, init)

    def loop(self, name: str, *, init: S) -> Loop[S]:
        """Loops until an iteration calls `it.stop()`, each iteration a sealed
        scope of the case, as in `ctx.each`. Iteration i sees the state
        iteration i - 1 left, starting from `init`, and `it.item` is None.
        Read the final state from the loop's `.state` once the loop ends.

            pages = ctx.loop("pages", init=Running())
            async for it in pages:
                page = await ctx.tool(list_page, req.customer_id, it.state.cursor)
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
        self._claim("loop", name)
        return Loop(self, name, init)

    def _claim(self, kind: str, name: str) -> None:
        """Checks that a `ctx.each` or `ctx.loop` named `name` may start here, once per run."""
        if self._scope is not None or self.workflow.is_check or not self.workflow.seals:
            raise UsageError(
                f"ctx.{kind} runs only in a workflow body, not in a step, an iteration, a check or a handler"
            )
        if (kind, name) in self._loops:
            raise UsageError(f"ctx.{kind}({name!r}) reached twice in one run; give each loop its own name")
        self._loops.add((kind, name))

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
                ctx.model(prompt, output=Intent),
                ctx.tool(track, order.tracking_no) if order.tracking_no else None,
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
        self._no_check("wait on the first of several")
        if not waits:
            raise UsageError("ctx.first needs at least one wait")
        return _First(self, waits, name)

    def sleep(self, duration: timedelta, *, name: str) -> Pending[None]:
        """Waits `duration`, counted from the first time the case reached the sleep
        named `name`. Re-runs do not push the deadline back. `name` must be unique
        within the case.

            await ctx.sleep(timedelta(days=3), name="follow-up")
        """
        self._no_check("sleep")
        return _Sleep(self, name, None, duration)

    def sleep_until(self, when: datetime, *, name: str) -> Pending[None]:
        """Waits until `when`, an absolute, timezone-aware time, usually taken from
        data. Unlike `sleep`, a re-run that computes a different `when` moves the
        deadline. Raises UsageError for a naive datetime."""
        self._no_check("sleep")
        return _Sleep(self, name, when, None)

    def undo(self) -> Pending[None]:
        """Undoes this case's committed work: every confirmed effect, of this
        body or of a step or iteration it still reaches, whose action declares
        `undo=`, newest confirmed first. Each undo is declared only once the
        newer ones have confirmed. Await it: it returns once every one has
        confirmed, and raises EffectFailedError (or another EffectError) if
        one does not.

            try:
                for name, booking in BOOK.items():
                    refs[name] = await ctx.act(booking, Booking(trip_id=t.trip_id))
            except EffectFailedError:   # also an undone booking, on a later run
                await ctx.undo()
                return None

        An undone effect is `compensated`: awaiting it raises EffectUndoneError,
        an EffectFailedError, so a saga that undoes on failure reaches
        `ctx.undo()` again on every later run and finds nothing left to undo.
        The undo's args are `undo_args(args, result)`, by default the effect's
        own args. Raises UsageError if the endpoint does not serve the undone
        action."""
        self._no_check("undo")
        return _Undo(self)

    def keep_open(
        self, duration: timedelta | None = None, *, until: datetime | None = None, name: str = "watch"
    ) -> None:
        """Keeps the case reactive after the body returns, until `duration` has
        passed since the first run that called this, or until the aware datetime
        `until`. Returning then does not end the case: the returned value is
        what the case currently decides, and a change to anything the body read
        re-runs it. The deadline is a timer named `name`. Once it fires, the
        body runs once more, and returning ends the case.

            ctx.keep_open(timedelta(days=120))
            if ctx.get(payments, t.order_id).open_chargeback:
                return "chargeback"   # a refund an earlier run made is now unwanted

        Each run that returns withdraws what it no longer declares, so a body
        that changes its mind should return rather than wait: a run that is
        waiting or failed holds everything earlier runs declared. Re-runs do not
        move a `duration` deadline. An `until` deadline moves with the data it
        is computed from, as `sleep_until` does.

        Raises UsageError with neither or both of `duration` and `until`, with a
        naive `until`, or when called in a step, an iteration, a check or a
        handler."""
        if (duration is None) == (until is None):
            raise UsageError("keep_open takes a duration or until=, exactly one of them")
        if self._scope is not None or not self.workflow.seals:
            raise UsageError(
                "ctx.keep_open runs only in a workflow body, not in a step, an iteration, a check or a handler"
            )
        key = after_key(self.workflow.name, self.key, f"keep_open:{name}")
        fire_at = ms_of(until) if until is not None else self._timers.get(key, self._read_at + ms(duration))
        if self._get(key, fire_at=fire_at) is _ABSENT:
            self._open = True

    def until(
        self,
        view: View[T],
        key: Any,
        predicate: Callable[[T], bool],
        *,
        timeout: timedelta | None = None,
        name: str | None = None,
    ) -> Pending[T | None]:
        """Waits until the row `key` of `view` exists and `predicate(row)` holds.
        Await it for the row. With `timeout`, it returns None once the
        deadline passes first. The deadline is fixed when the body first waits,
        as with `sleep`, and is named `name`, by default after the view and key.

            shipped = await ctx.until(orders, o.order_id, lambda r: r.tracking_no is not None,
                                      timeout=timedelta(days=2))
            if shipped is None:
                return "late"

        The row is read on every run, so a later run returns the row as soon as
        the predicate holds, even after a timeout returned None."""
        self._no_check("wait")
        return _Until(self, view, key, predicate, timeout, name)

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
        self._no_check("wait")
        return _Signal(self, name, timeout)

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

    def _effect_issue(
        self,
        action: Action[Any, Any],
        key: str,
        args_json: dict[str, Any],
        reissue: EffectFailedError | None,
        compensates: str | None,
    ) -> tuple[str, int]:
        """Choose an explicit reissue, or advance past compensated generations."""
        issue = 0
        if reissue is not None:
            if reissue.effect_id != effect_id(action.name, key, args_json, reissue.issue):
                raise UsageError(
                    f"{action.name}: reissue= is the error of effect {reissue.effect_id}, not of this action and args"
                )
            issue = reissue.issue + 1
        eid = effect_id(action.name, key, args_json, issue)
        if reissue is None and compensates is None:
            # A step run again after an automatic undo redoes what was undone.
            while issue < self._generation and self._compensated(eid):
                issue += 1
                eid = effect_id(action.name, key, args_json, issue)
        return eid, issue

    @staticmethod
    def _budget_value(action: Action[A, Any], args_obj: A) -> float | None:
        value = None
        if action.budget is not None and action.budget.value is not None:
            value = float(action.budget.value(args_obj))
            if not math.isfinite(value):
                raise UsageError(f"{action.name}: budget value has no JSON form (NaN or Infinity): {value}")
        return value

    def act(
        self,
        action: Action[A, R],
        args: A | Mapping[str, Any],
        *,
        timeout: timedelta | None = None,
        reissue: EffectFailedError | None = None,
        compensates: str | None = None,
    ) -> EffectHandle[R]:
        """Declares an effect of `action` and returns its handle. Nothing runs
        here: the effect waits for the gate, which admits it once it has been
        declared continuously for the action's settle window and no pause, check,
        budget or conflict holds it. Only then does the action body run.

        Await the handle for what the body returned, validated into its return
        annotation. Awaiting raises EffectFailedError, EffectUnknownError or
        EffectSupersededError if the effect ends in that state instead,
        EffectUndoneError (an EffectFailedError) if an effect that compensates
        it confirmed, and, with `timeout`, EffectTimeoutError if the deadline
        passes first. All are EffectErrors. A handle left unawaited is fire and
        forget:

            ctx.act(notify, notice)  # fire and forget
            receipt = await ctx.act(refund, Refund(order_id=o, amount_cents=4000))  # wait for it
            try:
                ref = await ctx.act(rebook, args, timeout=timedelta(hours=1))
            except EffectError as e:
                return {"action": "rebook_failed", "state": e.state}

        `args` is the action's args type, or a mapping validated into it. Its
        identity is (action, args): re-declaring the same effect on a replay is a
        no-op, and an effect is not scoped to a case, so two cases declaring equal
        args under one key share one effect. A body that stops declaring an
        effect before admission withdraws it. Different args under the same
        `key=` fields are a conflict, held for an operator.

        The body sees its own effects. Once an effect has happened the body runs
        again, and its reads show the world as the effect left it, as soon as the
        source's rows reflect it. So base the decision to act only
        on facts the effect leaves unchanged, or that still justify it afterwards.
        Checking a balance the effect itself reduces would reverse the decision
        after the effect is done. Leave such checks to the target, which sees
        each idempotency key once.

        A failed or undone effect never runs again under its ID, except in a
        step run afresh after an automatic undo (see `step`). To declare it
        again, pass the error as `reissue=`, which bumps the effect's issue:

            try:
                await ctx.act(ship, shipment)
            except EffectUndoneError as e:
                await ctx.act(ship, shipment, reissue=e)

        `compensates=` names, by effect ID, an effect this one undoes. When this
        one confirms, that one becomes `compensated` and frees its key, and a
        body that awaits it gets EffectUndoneError. The target is part of the
        compensating effect's key and identity, so each effect gets its own
        undo. A compensating effect is never revisited or orphaned itself:

            ctx.act(recall, Recall(order_id=e.args.order_id), compensates=e.effect_id)

        Raises UsageError if the args lack a `key=` field or do not serialize to
        an object, or if `reissue` is the error of another effect."""
        self._no_check("declare an effect")
        args_obj, args_json = self._effect_args(action, args)
        key = effect_key(action.key, args_json, compensates)
        eid, issue = self._effect_issue(action, key, args_json, reissue, compensates)
        value = self._budget_value(action, args_obj)
        prior = self._effects.get(eid)
        self._effects[eid] = (
            Effect(
                effect_id=eid,
                action=action.name,
                key=key,
                args=args_json,
                issue=issue,
                value=value,
                compensates=compensates,
                scope=self._scope,
            )
            if prior is None
            else self._tagged(prior, self._scope)
        )
        return EffectHandle(self, eid, action.name, issue, action.result_type, timeout)

    def log(self, msg: str, *, level: LogLevel = "info", **fields: Any) -> None:
        """Records a log line with structured `fields`. It is kept once per recorded
        run, not once per round or replay, so it is safe to log from replayed code."""
        self._logs.append(LogEntry(level=level, msg=msg, fields=to_json(fields)))
