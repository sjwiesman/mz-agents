"""Declaring workflows, views, steps, actions and tools.

Everything here is declarative: building a Workflow, decorating an action or a
tool, and binding views runs no workflow code. An `Endpoint` collects the
declarations into the manifest the runtime deploys from. Calling a Step, Action
or Tool object runs its body directly, which is how unit tests exercise them.
"""

from __future__ import annotations

import copy
import functools
import inspect
import typing
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, ParamSpec, Protocol, TypeVar, overload

from mz_agents.protocol.models import (
    CHECK_STEP,
    HANDLER_STEP,
    ActionDecl,
    BudgetDecl,
    CasesDecl,
    CheckDecl,
    FailureDecl,
    RevisitDecl,
    RetryPolicy,
    StepDecl,
    ToolDecl,
    ViewDecl,
    WorkflowDecl,
    WorkflowUses,
    WriteDecl,
)
from mz_agents.protocol.models import Idempotent as IdempotentDecl
from mz_agents.protocol.models import NotIdempotent as NotIdempotentDecl
from mz_agents.sdk.errors import UsageError
from mz_agents.sdk.jsonable import fields_of, from_json, json_schema
from mz_agents.sdk.timescale import ms  # Durations scale under Simulation.

if TYPE_CHECKING:
    from mz_agents.sdk.ctx import Ctx

A = TypeVar("A")
P = ParamSpec("P")
R = TypeVar("R")

_UNTYPED: Any = inspect.Parameter.empty


def _hints(fn: Callable) -> dict[str, Any]:
    """The function's resolved annotations. Called when a type is first needed,
    so annotations may name types defined later in the module. One that still
    cannot be resolved is an error, not a silently untyped parameter."""
    try:
        return typing.get_type_hints(fn)
    except Exception as e:
        raise UsageError(f"{fn.__qualname__}: cannot resolve its annotations ({e}); "
                         f"define the types they name at module level") from e


def _param_types(fn: Callable) -> list[Any]:
    hints = _hints(fn)
    return [hints.get(p.name, _UNTYPED) for p in inspect.signature(fn).parameters.values()]


async def _maybe_await(result: Any) -> Any:
    return await result if inspect.isawaitable(result) else result


@dataclass(frozen=True, kw_only=True)
class Retry:
    """How a tool call or an action attempt is retried: at most `max_attempts`
    attempts in all (1 means no retry), waiting `backoff` before the second and
    twice as long before each later one. An action reuses its idempotency key on
    every retry."""

    max_attempts: int = 1
    backoff: timedelta = timedelta(0)

    def decl(self) -> RetryPolicy:
        return RetryPolicy(max_attempts=self.max_attempts, backoff_ms=ms(self.backoff))


@dataclass(frozen=True, kw_only=True)
class Idempotent:
    """The action's target deduplicates requests by idempotency key for at least
    `ttl`, so retrying is safe.

    An attempt whose outcome is unknown is retried with the same key while
    within `ttl` of the first attempt, and only then becomes `unknown`. A body
    exception that is not one of RetryableError, PermanentError or
    OutcomeUnknownError counts as retryable."""

    ttl: timedelta

    def decl(self) -> IdempotentDecl:
        return IdempotentDecl(kind="idempotent", ttl_ms=ms(self.ttl))


@dataclass(frozen=True)
class NotIdempotent:
    """The action's target cannot deduplicate requests. The default.

    An attempt whose outcome is unknown is never retried: the effect becomes
    `unknown` and goes to an operator. A body exception that is not one of
    RetryableError, PermanentError or OutcomeUnknownError counts as unknown.
    RetryableError is still retried."""

    def decl(self) -> NotIdempotentDecl:
        return NotIdempotentDecl(kind="not_idempotent")


@dataclass(frozen=True)
class Rate:
    """At most `count` admissions per sliding window `per`, for `Budget(rate=...)`:
    `Rate(10, per=timedelta(seconds=1))`."""

    count: int
    per: timedelta


@dataclass(frozen=True, kw_only=True)
class Budget:
    """Limits on how fast an action's effects are admitted, shared by every effect
    of the action across all cases and workflows. An effect over budget waits at
    the gate until older spend leaves the window. Nothing fails.

    rate         a Rate: at most that many admissions per window.
    value        args -> the effect's value, for example `lambda r: r.amount_cents`.
                 It must be finite.
    value_limit  the most total value admitted per `window`. Needs `value`.

        @action("payments.refund", key=("order_id",),
                budget=Budget(rate=Rate(100, per=timedelta(minutes=1)),
                              value=lambda r: r.amount_cents, value_limit=5_000_000))
    """

    rate: Rate | None = None
    value: Callable[[Any], float] | None = None
    value_limit: float | None = None
    window: timedelta = timedelta(days=1)

    def __post_init__(self) -> None:
        if (self.value_limit is None) != (self.value is None):
            raise UsageError("a value budget needs both value= and value_limit=")

    def decl(self) -> BudgetDecl:
        return BudgetDecl(
            rate_count=None if self.rate is None else self.rate.count,
            rate_ms=None if self.rate is None else ms(self.rate.per),
            value_limit=self.value_limit, value_ms=None if self.value_limit is None else ms(self.window))


@dataclass(frozen=True)
class View:
    """A relation bound for point reads by key, as `Workflow.view` returns it.
    `key=None` binds a single-row relation."""

    relation: str
    key: str | None
    columns: tuple[str, ...]

    def decl(self) -> ViewDecl:
        return ViewDecl(relation=self.relation, key=self.key, columns=list(self.columns))


@dataclass(frozen=True)
class CaseSource:
    relation: str
    key: str
    columns: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class Writes:
    """A predicted world write of an action: the value one field will hold once
    the action has happened, for `@action(writes=[...])`.

    The row is the one of `view` keyed by the args field `key_arg`.
    `value(current, args)` returns `field`'s new value, given its current value
    (None if absent) and the action's args.

        Writes(view=payments, key_arg="order_id", field="refunded_cents",
               value=lambda current, r: (current or 0) + r.amount_cents)

    Declaring the effect reads `field`, so a change to it before admission
    re-runs the step. Once the effect is admitted, reads of the field see the
    prediction until the source itself changes it, so a step that re-runs
    before the source catches up sees the world as the action leaves it rather
    than acting again. The prediction is dropped if the effect fails.
    """

    view: View
    key_arg: str
    field: str
    value: Callable[[Any, Any], Any]

    def decl(self) -> WriteDecl:
        return WriteDecl(relation=self.view.relation, key_arg=self.key_arg, field=self.field)


class Action(Generic[A]):
    """A side effect, declared with `@action(...)`. Steps declare effects of it with
    `ctx.act`, and the body runs only after the gate admits one. Calling the
    action runs its body directly, for tests."""

    def __init__(self, fn: Callable[[A, str], Any], name: str, *, key: Sequence[str], args: Any,
                 settle: timedelta, writes: Sequence[Writes], idempotency: Idempotent | NotIdempotent,
                 retry: Retry, budget: Budget | None = None) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self._args = args
        self.name = name
        self.key = tuple(key)
        self.settle = settle
        self.writes = tuple(writes)
        self.idempotency = idempotency
        self.retry = retry
        self.budget = budget
        self._confirm_when: Callable[..., Any] | None = None
        self._hold_while: Callable[..., Any] | None = None

    def __call__(self, args: A, idempotency_key: str) -> Any:
        return self._fn(args, idempotency_key)

    @functools.cached_property
    def args_type(self) -> Any:
        if self._args is not None:
            return self._args
        types = _param_types(self._fn)
        return types[0] if types else _UNTYPED

    def decode_args(self, args: Any) -> A:
        """JSON args -> the action's args type."""
        return from_json(self.args_type, args)

    def with_body(self, fn: Callable[[A, str], Any]) -> Action[A]:
        """A copy of this action whose body is `fn`, for scripting it in tests."""
        c = copy.copy(self)
        c._fn = fn
        return c

    def confirm_when(self, fn: Callable[[Ctx, A, Attempt], bool | Awaitable[bool]]) -> Callable[..., Any]:
        """`@action.confirm_when`: decides when an executed effect counts as confirmed.

        Without it, an effect is confirmed as soon as its body succeeds. With it,
        the effect stays `executed` until `fn(ctx, args, attempt)` returns True,
        and `ctx.confirmed` waits until then. `fn` may only read (`ctx.read`), and
        looks for proof of this attempt, usually the target system's record of
        its idempotency key. It is re-evaluated whenever what it read changes.
        Nothing polls. It must return a bool. Returns `fn`.

            @pay.confirm_when
            def receipt_settled(ctx: Ctx, args: Payout, attempt: Attempt) -> bool:
                row = ctx.read(receipts, attempt.idempotency_key, fields=("status",))
                return row is not None and row.status == "settled"

        The views it reads must be declared by some workflow of the endpoint.
        """
        self._confirm_when = fn
        return fn

    def hold_while(self, fn: Callable[[Ctx, A], bool | Awaitable[bool]]) -> Callable[..., Any]:
        """`@action.hold_while`: a circuit breaker. While `fn(ctx, args)` returns True
        for an effect, the effect waits at the gate, and the step that declared it
        does not re-run. `fn` may only read (`ctx.read`) and must return a bool.
        It fails closed: until it has returned False on current data, the effect
        is held. Returns `fn`.

            @pay.hold_while
            def bank_down(ctx: Ctx, args: Payout) -> bool:
                row = ctx.read(health, "bank", fields=("healthy",))
                return row is None or not row.healthy
        """
        self._hold_while = fn
        return fn

    def decl(self) -> ActionDecl:
        return ActionDecl(
            name=self.name,
            key=list(self.key),
            args_schema=json_schema(self.args_type) or {"type": "object"},
            settle_ms=ms(self.settle),
            writes=[w.decl() for w in self.writes],
            idempotency=self.idempotency.decl(),
            retry=self.retry.decl(),
            budget=None if self.budget is None else self.budget.decl(),
        )

    def __repr__(self) -> str:
        return f"<action {self.name}>"


class _ActionDecorator(Protocol):
    def __call__(self, fn: Callable[[A, str], Any], /) -> Action[A]: ...


def action(
    name: str,
    *,
    key: Sequence[str],
    args: Any = None,
    settle: timedelta = timedelta(0),
    writes: Sequence[Writes] = (),
    idempotency: Idempotent | NotIdempotent = NotIdempotent(),
    retry: Retry = Retry(),
    budget: Budget | None = None,
) -> _ActionDecorator:
    """Declares an action: a side effect steps request with `ctx.act`.

    The decorated body is `fn(args, idempotency_key)`, sync or async, and runs in
    the endpoint once the gate admits an effect. Pass `idempotency_key` to the
    target so it can deduplicate retries. The body classifies its own failures
    by raising RetryableError, PermanentError or OutcomeUnknownError. Any other
    exception is classified by `idempotency`. Its return value is recorded.

    name         a stable name, unique within the endpoint.
    key          the args fields that name the business object the effect acts
                 on. Two effects with equal key fields but different args are a
                 conflict, held for an operator.
    args         the args type. Default: the annotation of the body's first
                 parameter (a pydantic model or dataclass).
    settle       how long an effect must stay declared before it is admitted, so
                 a decision that flips back and forth never reaches the target.
    writes       predicted world writes (see Writes).
    idempotency  Idempotent(ttl=...) or NotIdempotent() (the default).
    retry        Retry policy for attempts.
    budget       a Budget shared by every effect of the action.

        @action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
                idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5))
        async def refund(args: Refund, idempotency_key: str) -> None:
            await payments.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    """

    def wrap(fn: Callable[[Any, str], Any]) -> Action[Any]:
        return Action(fn, name, key=key, args=args, settle=settle, writes=writes, idempotency=idempotency, retry=retry,
                      budget=budget)

    return wrap  # type: ignore[return-value]


class Tool(Generic[P, R]):
    """An external read, declared with `@tool(...)` and called with `ctx.tool`. The
    body runs in the endpoint only when the case has no recorded answer for the
    call. Calling the tool runs its body directly, for tests."""

    def __init__(self, fn: Callable[P, Any], name: str, *, version: str, retry: Retry) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self.name = name
        self.version = version
        self.retry = retry

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any:
        return self._fn(*args, **kwargs)

    @functools.cached_property
    def param_types(self) -> list[Any]:
        return _param_types(self._fn)

    @functools.cached_property
    def result_type(self) -> Any:
        return _hints(self._fn).get("return", _UNTYPED)

    def with_body(self, fn: Callable[P, Any]) -> Tool[P, R]:
        """A copy of this tool whose body is `fn`, for scripting it in tests."""
        c = copy.copy(self)
        c._fn = fn
        return c

    def decl(self) -> ToolDecl:
        return ToolDecl(
            name=self.name,
            version=self.version,
            args_schema={"type": "array", "prefixItems": [json_schema(t) for t in self.param_types]},
            result_schema=json_schema(self.result_type),
            retry=self.retry.decl(),
        )

    def __repr__(self) -> str:
        return f"<tool {self.name}@{self.version}>"


class _ToolDecorator(Protocol):
    @overload
    def __call__(self, fn: Callable[P, Awaitable[R]], /) -> Tool[P, R]: ...
    @overload
    def __call__(self, fn: Callable[P, R], /) -> Tool[P, R]: ...


def tool(name: str, *, version: str = "1", retry: Retry = Retry()) -> _ToolDecorator:
    """Declares a tool: an external read a step makes with `ctx.tool`.

    The body is sync or async. Its parameters and return annotation define the
    arguments and result, which must be JSON-able. Tools must be safe to repeat:
    the body is retried on any exception except PermanentError, which records
    the error at once. Bump `version` when the body's behavior changes, so
    answers recorded by the old version stop being reused.

        @tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
        async def track(tracking_no: str) -> Tracking:
            return Tracking(status=await carrier.status(tracking_no))
    """

    def wrap(fn: Callable[..., Any]) -> Tool[Any, Any]:
        return Tool(fn, name, version=version, retry=retry)

    return wrap  # type: ignore[return-value]


class Step:
    """A step of a workflow, as `@wf.step` returns it. Calling it runs its body
    directly, for tests: `await triage(ctx, ticket)`."""

    def __init__(self, workflow: Workflow, fn: Callable[..., Any], after: Step | None) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self.workflow = workflow
        self.name: str = fn.__name__
        self.after = after

    def __call__(self, ctx: Ctx, inp: Any) -> Any:
        return self._fn(ctx, inp)

    @functools.cached_property
    def input_type(self) -> Any:
        types = _param_types(self._fn)
        return types[1] if len(types) > 1 else _UNTYPED

    def __repr__(self) -> str:
        return f"<step {self.workflow.name}.{self.name}>"


@dataclass(frozen=True)
class Attempt:
    """The admitted effect a `confirm_when` check looks for proof of.
    `idempotency_key` is the key the action body was given."""

    effect_id: str
    idempotency_key: str


EffectState = Literal["admitted", "attempting", "executed", "confirmed"]


@dataclass(frozen=True)
class CommittedEffect(Generic[A]):
    """An effect already admitted, as a revisit handler sees it. `args` are
    decoded to the action's args type when the endpoint serves the action, and
    left as JSON otherwise."""

    effect_id: str
    action: str
    args: A
    state: EffectState


@dataclass(frozen=True)
class Revisit:
    """What a `@wf.revisit` handler receives: the step's admitted effects that its
    latest run no longer declares."""

    effects: list[CommittedEffect[Any]]


@dataclass(frozen=True)
class FailedEffect(Generic[A]):
    """What an `@wf.on_effect_failed` handler receives. `error` is the failure's
    message, and `issue` counts earlier re-issues (0 for the original). Pass it
    as `supersedes=` to re-issue the effect under a fresh idempotency key."""

    effect_id: str
    action: str
    args: A
    error: str | None
    issue: int = 0


class Workflow:
    """A named workflow: where its cases come from, what it reads, and its steps.

        wf = Workflow("order_exception")
        wf.cases("support.open_tickets", key="case_id")
        orders = wf.view("support.orders", key="order_id", columns=("total_cents", "tracking_no"))

        @wf.step
        async def triage(ctx: Ctx, ticket: Ticket) -> Evidence: ...

        @wf.step(after=triage)
        async def resolve(ctx: Ctx, ev: Evidence) -> Remedy: ...

    A case is one run of the workflow, identified by a case ID. Cases come from
    a relation (`cases`), from code (`Client.start`), or from a parent
    (`ctx.child`). `children` names the workflows this one may start with
    `ctx.child`. By default it is every other workflow served by the same
    endpoint.
    """

    def __init__(self, name: str, *, children: Sequence[str | Workflow] | None = None) -> None:
        self.name = name
        self.views: list[View] = []
        self.case_source: CaseSource | None = None
        self.steps: list[Step] = []
        self._children = None if children is None else [c if isinstance(c, str) else c.name for c in children]
        # Set only on the virtual workflows the SDK derives (checks and handlers).
        self._check: CheckDecl | None = None
        self._revisit_of: RevisitDecl | None = None
        self._failure_of: FailureDecl | None = None
        self._revisit_handlers: dict[str, Callable[..., Any]] = {}
        self._failure_handlers: dict[str, tuple[Action[Any], Callable[..., Any]]] = {}

    def __repr__(self) -> str:
        return f"<workflow {self.name}>"

    @property
    def is_check(self) -> bool:
        return self._check is not None

    def view(self, relation: str, *, key: str | None, columns: Sequence[str]) -> View:
        """Binds a relation for `ctx.read`, keyed by the column `key`, or with
        `key=None` a relation of one row. Only `columns` can ever be read, and a
        relation may be bound once per workflow. Returns the View to pass to
        `ctx.read`. Every workflow of an endpoint must give a relation the same key."""
        if any(v.relation == relation for v in self.views):
            raise UsageError(f"{self.name}: view {relation} declared twice")
        v = View(relation, key, tuple(columns))
        self.views.append(v)
        return v

    def view_of(self, relation: str) -> View | None:
        return next((v for v in self.views if v.relation == relation), None)

    def cases(self, relation: str, *, key: str, columns: Sequence[str] | None = None) -> None:
        """Names the relation cases come from: a row appearing starts a case keyed by
        its `key` column, and the row retracting cancels the case. The row's
        `columns` are the first step's input. They default to the fields of that
        step's input type.

        A workflow without a case relation starts its cases from code
        (`Client.start`) or as children (`ctx.child`)."""
        self.case_source = CaseSource(relation, key, tuple(columns) if columns is not None else ())

    @overload
    def step(self, fn: Callable[..., Any], /) -> Step: ...
    @overload
    def step(self, *, after: Step | None = None) -> Callable[[Callable[..., Any]], Step]: ...

    def step(self, fn: Callable[..., Any] | None = None, *, after: Step | None = None) -> Any:
        """Declares a step. `@wf.step` declares the first step, whose input is the
        case input. `@wf.step(after=x)` declares one whose input is x's latest
        output, and which re-runs when that output changes. A step is
        `async def name(ctx, inp) -> output`, and its annotation of `inp` is the
        type the input is validated into. Its return value must be JSON-able.

        Raises UsageError if two steps omit `after=`, a name repeats, or `after`
        is a step of another workflow."""

        def wrap(f: Callable[..., Any]) -> Step:
            if after is None and any(s.after is None for s in self.steps):
                raise UsageError(f"{self.name}: only one step may omit after=")
            if after is not None and after.workflow is not self:
                raise UsageError(f"{self.name}: after={after!r} belongs to another workflow")
            if any(s.name == f.__name__ for s in self.steps):
                raise UsageError(f"{self.name}: step {f.__name__} declared twice")
            s = Step(self, f, after)
            self.steps.append(s)
            return s

        return wrap(fn) if fn is not None else wrap

    def revisit(self, step: Step) -> Callable[[Callable[[Ctx, Revisit], Any]], Callable[[Ctx, Revisit], Any]]:
        """`@wf.revisit(step)`: handles effects that `step` stopped declaring after
        they were already admitted, too late to withdraw. This happens when a
        re-run decides differently, or the case is cancelled.

        The handler runs once the step's latest run is done (a pending run is
        still deciding) and receives a Revisit listing those effects. It is a
        full step: it can read, call models and declare effects, typically
        compensating ones, which pass the gate like any other. Returns the
        handler.

            @wf.revisit(decide)
            async def undo(ctx: Ctx, change: Revisit) -> None:
                for e in change.effects:
                    if e.action == ship.name:
                        ctx.act(recall, Recall(order_id=e.args.order_id))
        """
        if step.workflow is not self:
            raise UsageError(f"{step!r} is not a step of {self.name}")

        def wrap(fn: Callable[[Ctx, Revisit], Any]) -> Callable[[Ctx, Revisit], Any]:
            self._revisit_handlers[step.name] = fn
            return fn

        return wrap

    def on_effect_failed(self, action: Action[A]) -> Callable[[Callable[[Ctx, FailedEffect[A]], Any]],
                                                              Callable[[Ctx, FailedEffect[A]], Any]]:
        """`@wf.on_effect_failed(action)`: runs once per effect of `action` from this
        workflow that reaches `failed`, and receives a FailedEffect. It is a full
        step, like a revisit handler. Not for `unknown` outcomes, which go to an
        operator. Returns the handler.

            @wf.on_effect_failed(ship)
            async def retry_once(ctx: Ctx, effect: FailedEffect) -> None:
                if effect.issue == 0:
                    ctx.act(ship, effect.args, supersedes=effect)
        """

        def wrap(fn: Callable[[Ctx, FailedEffect[A]], Any]) -> Callable[[Ctx, FailedEffect[A]], Any]:
            self._failure_handlers[action.name] = (action, fn)
            return fn

        return wrap

    def step_named(self, name: str) -> Step | None:
        return next((s for s in self.steps if s.name == name), None)

    @property
    def root(self) -> Step:
        return next(s for s in self.steps if s.after is None)

    def case_columns(self) -> tuple[str, ...]:
        src = self.case_source
        if src is None:
            return ()
        if src.columns:
            return src.columns
        fields = fields_of(self.root.input_type)
        if fields is None:
            raise UsageError(f"{self.name}: pass columns= to wf.cases, or annotate the first step's input type")
        return fields

    def case_view(self) -> View | None:
        """The case relation as a view, with the columns cases carry."""
        src = self.case_source
        return None if src is None else View(src.relation, src.key, self.case_columns())

    def children(self, served: Sequence[Workflow]) -> list[str]:
        if self._children is not None:
            return list(self._children)
        return [w.name for w in served if w is not self]

    def decl(self, *, actions: Sequence[Action[Any]], tools: Sequence[Tool[..., Any]],
             served: Sequence[Workflow]) -> WorkflowDecl:
        if not self.steps:
            raise UsageError(f"workflow {self.name} has no steps")
        src = self.case_source
        if self.is_check:
            actions, tools, served = (), (), [self]
        return WorkflowDecl(
            name=self.name,
            cases=None if src is None else CasesDecl(relation=src.relation, key=src.key, columns=list(self.case_columns())),
            check=self._check,
            revisit=self._revisit_of,
            on_failed=self._failure_of,
            steps=[StepDecl(name=s.name, after=s.after.name if s.after else None) for s in self.steps],
            views=[v.decl() for v in self.views],
            uses=WorkflowUses(
                actions=[a.name for a in actions],
                tools=[t.name for t in tools],
                children=self.children(served),
            ),
        )


def merge_views(views: Sequence[View]) -> list[View]:
    """One view per relation, with the union of every declaration's columns.
    Workflows may declare different columns of a shared relation, but a relation
    has one key: declaring it with two is an error."""
    merged: dict[str, View] = {}
    for v in views:
        prior = merged.get(v.relation)
        if prior is None:
            merged[v.relation] = v
            continue
        if prior.key != v.key:
            raise UsageError(f"{v.relation} is declared with key {prior.key!r} and with key {v.key!r}; "
                             f"a relation has one key")
        merged[v.relation] = View(v.relation, v.key,
                                  prior.columns + tuple(c for c in v.columns if c not in prior.columns))
    return list(merged.values())


def world_views(workflows: Sequence[Workflow]) -> list[View]:
    """Every relation `workflows` read, views and case relations, merged
    (merge_views). Raises if two of them key a relation differently."""
    return merge_views([v for w in workflows for v in w.views]
                       + [cv for w in workflows if (cv := w.case_view()) is not None])


def check_workflows(action: Action[Any], views: Sequence[View]) -> list[Workflow]:
    """The virtual workflows that evaluate an action's checks. Their cases are
    effects, their input is {effect_id, args}, and their one step returns a
    bool. They read `views`, the endpoint's world_views, since a check may read
    any relation the endpoint declares."""
    out = []
    checks: tuple[tuple[Literal["confirm", "hold"], Callable[..., Any] | None, str], ...] = (
        ("confirm", action._confirm_when, "confirm_when"), ("hold", action._hold_while, "hold_while"))
    for kind, fn, label in checks:
        if fn is None:
            continue
        wf = Workflow(f"{kind}:{action.name}", children=())
        wf._check = CheckDecl(kind=kind, action=action.name)
        wf.views = list(views)

        async def check(ctx: Any, inp: Any, kind: str = kind, fn: Callable[..., Any] = fn,
                        label: str = label) -> bool:
            extra = (Attempt(inp["effect_id"], inp["effect_id"]),) if kind == "confirm" else ()
            result = await _maybe_await(fn(ctx, action.decode_args(inp["args"]), *extra))
            if not isinstance(result, bool):
                raise UsageError(f"{action.name}.{label} must return a bool")
            return result

        check.__name__ = CHECK_STEP
        wf.step(check)
        out.append(wf)
    return out


def _handler(wf: Workflow, name: str, fn: Callable[..., Any], make_input: Callable[[Any], Any]) -> Workflow:
    h = Workflow(name, children=wf._children)
    h.views = list(wf.views)

    async def handle(ctx: Any, inp: Any) -> Any:
        return await _maybe_await(fn(ctx, make_input(inp)))

    handle.__name__ = HANDLER_STEP
    h.step(handle)
    return h


def handler_workflows(wf: Workflow, actions: Mapping[str, Action[Any]]) -> list[Workflow]:
    """The virtual workflows for `wf`'s revisit and on_effect_failed handlers. They
    read `wf`'s views and may start `wf`'s children. `actions` are the served
    actions, by name, for decoding effect args."""

    def committed(e: Any) -> CommittedEffect[Any]:
        a = actions.get(e["action"])
        return CommittedEffect(effect_id=e["effect_id"], action=e["action"], state=e["state"],
                               args=e["args"] if a is None else a.decode_args(e["args"]))

    out = []
    for step, fn in wf._revisit_handlers.items():
        h = _handler(wf, f"revisit:{wf.name}:{step}", fn,
                     lambda inp: Revisit(effects=[committed(e) for e in inp["effects"]]))
        h._revisit_of = RevisitDecl(workflow=wf.name, step=step)
        out.append(h)
    for action_name, (action, fn) in wf._failure_handlers.items():
        def failed(inp: Any, action: Action[Any] = action) -> FailedEffect[Any]:
            return FailedEffect(effect_id=inp["effect_id"], action=inp["action"],
                                args=action.decode_args(inp["args"]), error=inp.get("error"),
                                issue=int(inp.get("issue") or 0))

        h = _handler(wf, f"failed:{wf.name}:{action_name}", fn, failed)
        h._failure_of = FailureDecl(workflow=wf.name, action=action_name)
        out.append(h)
    return out
