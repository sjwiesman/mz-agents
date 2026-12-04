"""Declarations of workflows, views, actions and observables.

Everything here is declarative: building a Workflow, decorating an action or a
observable, and declaring views runs no workflow code. An `Endpoint` collects the
declarations into the manifest the runtime deploys from. Calling an Action or
Observable object runs its body directly, which is how unit tests exercise them.
"""

from __future__ import annotations

import copy
import functools
import inspect
import typing
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, ParamSpec, Protocol, TypeVar, overload

from pydantic import BaseModel

from mz_workflows.protocol.models import (
    ActionDecl,
    BudgetDecl,
    CasesDecl,
    CheckDecl,
    Idempotent as IdempotentDecl,
    NotIdempotent as NotIdempotentDecl,
    ObservableDecl,
    RetryPolicy,
    UndoDecl,
    ViewDecl,
    WorkflowDecl,
    WorkflowUses,
)
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.jsonable import from_json, json_schema
from mz_workflows.sdk.timescale import ms  # Durations scale under Simulation.

if TYPE_CHECKING:
    from mz_workflows.sdk.ctx import Ctx

A = TypeVar("A")
T = TypeVar("T", bound=BaseModel)
P = ParamSpec("P")
R = TypeVar("R")

_UNTYPED: Any = inspect.Parameter.empty


def _hints(fn: Callable) -> dict[str, Any]:
    """The function's resolved annotations, `Annotated` metadata such as
    `Field(gt=0)` kept so it reaches the schema and the validation. Called when a
    type is first needed, so annotations may name types defined later in the module. One that still
    cannot be resolved is an error, not a silently untyped parameter."""
    try:
        return typing.get_type_hints(fn, include_extras=True)
    except Exception as e:
        name = getattr(fn, "__qualname__", None) or repr(fn)
        raise UsageError(
            f"{name}: cannot resolve its annotations ({e}); define the types they name at module level"
        ) from e


def _step_name(fn: Callable[..., Any]) -> str:
    """The name a step is declared under: its function's `__name__`. Other callables have no
    stable name, so they cannot be steps."""
    name = getattr(fn, "__name__", None)
    if not isinstance(name, str):
        raise UsageError(f"@wf.step takes a function, not {fn!r}")
    return name


@functools.cache
def _param_types(fn: Callable) -> list[Any]:
    hints = _hints(fn)
    return [hints.get(p.name, _UNTYPED) for p in inspect.signature(fn).parameters.values()]


@dataclass(frozen=True, kw_only=True)
class Retry:
    """How to retry a failed call.

    How an observation or an action attempt is retried: at most `max_attempts`
    attempts in all (1 means no retry), waiting `backoff` before the second and
    twice as long before each later one. An action reuses its idempotency key on
    every retry."""

    max_attempts: int = 1
    backoff: timedelta = timedelta(0)

    def decl(self) -> RetryPolicy:
        return RetryPolicy(max_attempts=self.max_attempts, backoff_ms=ms(self.backoff))


@dataclass(frozen=True, kw_only=True)
class Idempotent:
    """A promise that an action is safe to send twice.

    The action's target deduplicates requests by idempotency key for at least
    `ttl`, so retrying is safe.

    An attempt whose outcome is unknown is retried with the same key while
    within `ttl` of the first attempt, and only then becomes `unknown`. A body
    exception the action does not classify (RetryableError, PermanentError,
    OutcomeUnknownError, or a type listed in `@action(permanent=, retryable=)`)
    is an unknown outcome: the body may have written before it raised."""

    ttl: timedelta

    def decl(self) -> IdempotentDecl:
        return IdempotentDecl(kind="idempotent", ttl_ms=ms(self.ttl))


@dataclass(frozen=True)
class NotIdempotent:
    """A warning that an action is not safe to send twice.

    The action's target cannot deduplicate requests. The default.

    An attempt whose outcome is unknown is never retried: the effect becomes
    `unknown` and goes to an operator. A body exception the action does not
    classify (RetryableError, PermanentError, OutcomeUnknownError, or a type
    listed in `@action(permanent=, retryable=)`) is an unknown outcome.
    RetryableError, and a type listed in `retryable=`, is still retried."""

    def decl(self) -> NotIdempotentDecl:
        return NotIdempotentDecl(kind="not_idempotent")


@dataclass(frozen=True)
class Rate:
    """A rate limit.

    At most `count` admissions per sliding window `per`, for `Budget(rate=...)`:
    `Rate(10, per=timedelta(seconds=1))`."""

    count: int
    per: timedelta


@dataclass(frozen=True, kw_only=True)
class Budget:
    """A limit on how often an action runs and how much it spends.

    By default one budget covers every effect of the action, across all cases
    and workflows. `per=` gives each value of some args fields a budget of its
    own: `per=("customer_id",)` limits each customer separately. An effect over
    a limit waits at the gate until older spend leaves the window
    (`on_exceed="wait"`, the default), or is refused at once
    (`on_exceed="fail"`): it ends `failed`, nothing is written, and awaiting it
    raises BudgetExceededError, an EffectFailedError. Spend counts effects from
    their admission. An effect that ends `failed` stops counting, and so does
    one whose undo confirmed, unless `count_undone=True`. When several effects
    compete for the last of a budget, the one whose settle window ended first
    is admitted first.

    rate          a Rate: at most that many admissions per window, per partition.
    value         args -> the effect's value, for example `lambda r: r.amount_cents`.
                  It must be finite.
    value_limit   the most total value admitted per `window`, per partition. Needs `value`.
    window        the window of `value_limit`. Default: one day.
    per           args fields that partition the budget. Default: none, one partition.
    on_exceed     "wait" or "fail".
    count_undone  whether an effect whose undo confirmed still counts. Default: False.
    name          names the budget among the action's budgets, in errors and in the
                  `budget_usage` view. Default: "budget", or "budget1", "budget2", ...
                  when an action declares several.

        @action("payments.refund", key=("order_id",),
                budget=[Budget(rate=Rate(100, per=timedelta(minutes=1)), name="global"),
                        Budget(per=("customer_id",), rate=Rate(3, per=timedelta(days=30)),
                               on_exceed="fail", name="per_customer")])
    """

    rate: Rate | None = None
    value: Callable[[Any], float] | None = None
    value_limit: float | None = None
    window: timedelta = timedelta(days=1)
    per: Sequence[str] = ()
    on_exceed: Literal["wait", "fail"] = "wait"
    count_undone: bool = False
    name: str | None = None

    def __post_init__(self) -> None:
        if (self.value_limit is None) != (self.value is None):
            raise UsageError("a value budget needs both value= and value_limit=")
        if self.rate is None and self.value is None:
            raise UsageError("a budget needs rate= or value= and value_limit=")
        if self.on_exceed not in ("wait", "fail"):
            raise UsageError(f"on_exceed must be 'wait' or 'fail', not {self.on_exceed!r}")
        if isinstance(self.per, str):
            raise UsageError(f"per= takes a tuple of args fields, not the string {self.per!r}")
        object.__setattr__(self, "per", tuple(self.per))

    def decl(self, name: str = "budget") -> BudgetDecl:
        return BudgetDecl(
            name=self.name or name,
            per=list(self.per),
            rate_count=None if self.rate is None else self.rate.count,
            rate_ms=None if self.rate is None else ms(self.rate.per),
            value_limit=self.value_limit,
            value_ms=None if self.value_limit is None else ms(self.window),
            on_exceed=self.on_exceed,
            count_undone=self.count_undone,
        )


def _budgets(action: str, budget: Budget | Sequence[Budget] | None) -> tuple[tuple[str, Budget], ...]:
    """An action's budgets with their names, checked: each a Budget, names unique."""
    items = () if budget is None else (budget,) if isinstance(budget, Budget) else tuple(budget)
    for b in items:
        if not isinstance(b, Budget):
            raise UsageError(f"action {action}: budget= takes a Budget or a list of them, not {b!r}")
    default = ["budget"] if len(items) == 1 else [f"budget{i + 1}" for i in range(len(items))]
    named = tuple((b.name or d, b) for b, d in zip(items, default, strict=True))
    names = [n for n, _ in named]
    if len(set(names)) != len(names):
        raise UsageError(f"action {action}: budget names must be unique, got {names}")
    return named


def _detail(
    action: str, detail: Sequence[str], key: Sequence[str], budgets: Sequence[tuple[str, Budget]]
) -> tuple[str, ...]:
    """An action's detail= fields, checked: none is part of the effect's identity some other way."""
    if isinstance(detail, str):
        raise UsageError(f"action {action}: detail= takes a tuple of args fields, not the string {detail!r}")
    in_key = [f for f in detail if f in key]
    if in_key:
        raise UsageError(f"action {action}: {in_key} are key fields and cannot be detail=: the key is the identity")
    spent = [f for f in detail for _, b in budgets if f in b.per]
    if spent:
        raise UsageError(
            f"action {action}: {spent} partition a budget (per=) and cannot be detail=: one effect would "
            f"spend in two partitions"
        )
    return tuple(detail)


@dataclass(frozen=True)
class View(Generic[T]):
    """A table or view a workflow reads by key.

    A relation bound for point reads by key, as `view` declares it. `row` is
    the pydantic model a read returns, and its field names are the columns the
    view reads, `key` the column that identifies a row."""

    relation: str
    key: str
    row: type[T]
    description: str | None = field(default=None, compare=False)
    key_type: Any = field(default=str, compare=False)

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self.row.model_fields)

    def decl(self) -> ViewDecl:
        return ViewDecl(relation=self.relation, key=self.key, columns=list(self.columns))


def view(relation: str, *, key: str, row: type[T], description: str | None = None, key_type: Any = str) -> View[T]:
    """Declares a relation that workflows read with `ctx.rows`, keyed by the
    column `key`. `row` is a pydantic model whose field names are the columns
    read. Declare views once, at module level, and register them with
    `Endpoint(..., views=[...])`.

        class Order(BaseModel):
            total_cents: int
            tracking_no: str | None

        orders = view("support.orders", key="order_id", row=Order)

    Every view has a key. A relation that holds one row, such as a policy
    table, still needs a key column (a policy ID, say) for workflows to read it by.

    `description` says what a row is, for a model that is offered the view
    (`mz_workflows.agents.Read`).

    Several views may read one relation with different models, but a relation
    has one key. Raises UsageError if `key` is not a column name or `row` is
    not a pydantic model with at least one field."""
    if not isinstance(key, str) or not key:
        raise UsageError(f"view {relation}: key= must name the key column, not {key!r}")
    if not (isinstance(row, type) and issubclass(row, BaseModel) and row.model_fields):
        raise UsageError(f"view {relation}: row= must be a pydantic model with at least one field, not {row!r}")
    return View(relation, key, row, description, key_type)


@dataclass(frozen=True)
class Changes:
    """The column an action changes.

    What an action changes: the `field` of the row of `view` whose key is
    the action's arg `key_arg`. Declared with `@action(changes=[...])`.

        Changes(payments, "order_id", "refunded_cents")
    """

    view: View[Any]
    key_arg: str
    field: str

    def __post_init__(self) -> None:
        if self.field not in self.view.columns:
            raise UsageError(
                f"Changes: {self.field!r} is not a field of {self.view.relation} {list(self.view.columns)}"
            )


class Action(Generic[A, R]):
    """A side effect such as a payment or an email.

    A side effect, declared with `@action(...)`. Bodies declare effects of it with
    `ctx.maintain` or `ctx.commit`, and the body runs only after the gate admits one. `A` is the args
    type and `R` what the body returns. Calling the action runs its body
    directly, for tests."""

    # Copied from the decorated function by functools.update_wrapper.
    __name__: str
    __qualname__: str
    __wrapped__: Callable[..., Any]

    def __init__(
        self,
        fn: Callable[[A, str], Any],
        name: str,
        *,
        key: Sequence[str],
        args: Any,
        settle: timedelta,
        idempotency: Idempotent | NotIdempotent,
        retry: Retry,
        budget: Budget | Sequence[Budget] | None = None,
        permanent: tuple[type[BaseException], ...] = (),
        retryable: tuple[type[BaseException], ...] = (),
        on_conflict: Literal["hold", "first"] = "hold",
        undo: Action[Any, Any] | None = None,
        undo_args: Callable[[A, R], Any] | None = None,
        update: Action[Any, Any] | None = None,
        update_args: Callable[[A, R], Any] | None = None,
        changes: Sequence[Changes] = (),
        description: str | None = None,
        detail: Sequence[str] = (),
    ) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self._args = args
        self.name = name
        self.description = description
        self.key = tuple(key)
        self.settle = settle
        self.idempotency = idempotency
        self.retry = retry
        self.budgets = _budgets(name, budget)  # ((name, Budget), ...)
        self.detail = _detail(name, detail, self.key, self.budgets)
        self.permanent = tuple(permanent)
        self.retryable = tuple(retryable)
        overlap = [
            (p.__name__, r.__name__)
            for p in self.permanent
            for r in self.retryable
            if issubclass(p, r) or issubclass(r, p)
        ]
        if overlap:
            raise UsageError(
                f"action {name}: permanent= and retryable= overlap in {overlap}: an exception type is one or the other"
            )
        if on_conflict not in ("hold", "first"):
            raise UsageError(f"action {name}: on_conflict must be 'hold' or 'first', not {on_conflict!r}")
        self.on_conflict = on_conflict
        if undo_args is not None and undo is None:
            raise UsageError(f"action {name}: undo_args= needs undo=")
        if undo is not None and not isinstance(undo, Action):
            raise UsageError(f"action {name}: undo= must be an action, not {undo!r}")
        if update is not None and not isinstance(update, Action):
            raise UsageError(f"action {name}: update= must be an action, not {update!r}")
        if update is not None and undo is None:
            raise UsageError(f"action {name}: update= needs undo=: only a maintained effect is updated")
        if update_args is not None and update is None:
            raise UsageError(f"action {name}: update_args= needs update=")
        self.undo = undo
        self.undo_args = undo_args
        self.update = update
        self.update_args = update_args
        self.changes = tuple(changes)
        for c in self.changes:
            if not isinstance(c, Changes):
                raise UsageError(f"action {name}: changes= takes Changes(view, key_arg, field), not {c!r}")
        self._hold_while: Callable[..., Any] | None = None

    def __call__(self, args: A, idempotency_key: str) -> Any:
        return self._fn(args, idempotency_key)

    @functools.cached_property
    def args_type(self) -> Any:
        if self._args is not None:
            return self._args
        types = _param_types(self._fn)
        return types[0] if types else _UNTYPED

    @functools.cached_property
    def result_type(self) -> Any:
        return _hints(self._fn).get("return", _UNTYPED)

    def decode_args(self, args: Any) -> A:
        """JSON args -> the action's args type."""
        return from_json(self.args_type, args)

    def undo_of(self, args: Any, result: Any) -> Any:
        """The args of the undo of a confirmed effect of this action, from its
        JSON `args` and `result`: `undo_args(args, result)`, by default the
        effect's own args. Raises UsageError when the action has no undo."""
        if self.undo is None:
            raise UsageError(f"action {self.name} declares no undo")
        decoded = self.decode_args(args)
        if self.undo_args is None:
            return decoded
        return self.undo_args(decoded, from_json(self.result_type, result))

    def update_of(self, args: Any, prior: Any) -> Any:
        """The args of the update that replaces a confirmed effect of this action, from the new
        effect's JSON `args` and the JSON result `prior` the replaced effect confirmed with:
        `update_args(args, prior)`, by default the new args as the update action's args. Raises
        UsageError when the action has no update."""
        if self.update is None:
            raise UsageError(f"action {self.name} declares no update")
        if self.update_args is None:
            return self.update.decode_args(args)
        return self.update_args(self.decode_args(args), from_json(self.result_type, prior))

    def with_body(self, fn: Callable[[A, str], Any]) -> Action[A, R]:
        """A copy of this action whose body is `fn`, for scripting it in tests. The
        copy keeps this action's args and result types, whatever `fn` is annotated
        with."""
        _ = self.args_type, self.result_type  # Resolve from the original body before the copy swaps it.
        c = copy.copy(self)
        c._fn = fn
        return c

    def hold_while(self, fn: Callable[[Ctx, A], bool | Awaitable[bool]]) -> Callable[..., Any]:
        """`@action.hold_while`: a circuit breaker. While `fn(ctx, args)` returns True
        for an effect, the effect waits at the gate, and the step that declared it
        does not re-run. `fn` may only read (`ctx.rows`) and must return a bool.
        It fails closed: until it has returned False on current data, the effect
        is held. Returns `fn`.

            @pay.hold_while
            def bank_down(ctx: Ctx, args: Payout) -> bool:
                row = ctx.rows(health, fields=("healthy",)).get("bank")
                return row is None or not row.healthy
        """
        self._hold_while = fn
        return fn

    def decl(self) -> ActionDecl:
        fields = getattr(self.args_type, "model_fields", None)
        unknown = [] if fields is None else [f for f in self.detail if f not in fields]
        if unknown:
            raise UsageError(f"action {self.name}: detail= names {unknown}, which are not fields of its args")
        return ActionDecl(
            name=self.name,
            key=list(self.key),
            args_schema=json_schema(self.args_type) or {"type": "object"},
            settle_ms=ms(self.settle),
            idempotency=self.idempotency.decl(),
            retry=self.retry.decl(),
            budgets=[b.decl(n) for n, b in self.budgets],
            on_conflict=self.on_conflict,
            undo=None if self.undo is None else self.undo.name,
            update=None if self.update is None else self.update.name,
            detail=list(self.detail),
        )

    def identity(self, args_json: Mapping[str, Any]) -> dict[str, Any]:
        """The part of an effect's JSON args that says which effect it is: all but the `detail=` fields."""
        return {k: v for k, v in args_json.items() if k not in self.detail}

    def __repr__(self) -> str:
        return f"<action {self.name}>"


class _ActionDecorator(Protocol):
    """What `@action(...)` gives back. It turns a function into an Action."""

    @overload
    def __call__(self, fn: Callable[[A, str], Awaitable[R]], /) -> Action[A, R]: ...
    @overload
    def __call__(self, fn: Callable[[A, str], R], /) -> Action[A, R]: ...


def action(
    name: str,
    *,
    key: Sequence[str],
    args: Any = None,
    settle: timedelta = timedelta(0),
    idempotency: Idempotent | NotIdempotent | None = None,
    retry: Retry | None = None,
    budget: Budget | Sequence[Budget] | None = None,
    permanent: tuple[type[BaseException], ...] = (),
    retryable: tuple[type[BaseException], ...] = (),
    on_conflict: Literal["hold", "first"] = "hold",
    undo: Action[Any, Any] | None = None,
    undo_args: Callable[[Any, Any], Any] | None = None,
    update: Action[Any, Any] | None = None,
    update_args: Callable[[Any, Any], Any] | None = None,
    changes: Sequence[Changes] = (),
    description: str | None = None,
    detail: Sequence[str] = (),
) -> _ActionDecorator:
    """Declares an action: a side effect a body asks for with `ctx.maintain` or
    `ctx.commit`.

    The decorated body is `fn(args, idempotency_key)`, sync or async, and runs in
    the endpoint once the gate admits an effect. Pass `idempotency_key` to the
    target so it can deduplicate retries. The body classifies its own failures
    by raising RetryableError, PermanentError or OutcomeUnknownError, or an
    exception type listed in `permanent` or `retryable`. Any other exception is
    an unknown outcome, whatever `idempotency` says: the body may have written
    before it raised. `idempotency` then decides whether it is sent again. Its
    return value is recorded with the confirmed effect, and awaiting the effect
    returns it, validated into the body's return annotation. It must be
    JSON-able.

    name         a stable name, unique within the endpoint.
    key          the args fields that name the business object the effect acts
                 on. Two effects with equal key fields but different args are a
                 conflict, settled by `on_conflict`.
    args         the args type. Default: the annotation of the body's first
                 parameter (a pydantic model or dataclass).
    settle       how long an effect must stay declared before it is admitted, so
                 a decision that flips back and forth never reaches the target.
    idempotency  Idempotent(ttl=...) or NotIdempotent() (the default).
    retry        Retry policy for attempts. Default: Retry(), a single attempt.
    budget       a Budget, or a list of them, that limits how often effects are
                 admitted and how much they spend, across cases.
    permanent    exception types the body may raise for a failure retrying cannot
                 fix, like PermanentError: the effect fails at once.
    retryable    exception types the body may raise only when nothing was
                 written, like RetryableError: the attempt is retried per `retry`
                 and, once out of attempts, the effect fails. List a transport
                 error here only when the target could not have received the
                 request. No type may equal or subclass one in `permanent`.
    on_conflict  "hold" (the default): a conflict waits for an operator to choose
                 one version. "first": the version first declared, the one whose
                 settle window ends first, runs and the others are superseded.
    undo         the action that reverses a confirmed effect of this one. The
                 endpoint must serve it too. `ctx.maintain` needs it. The engine
                 declares it for a maintained effect the case stops declaring,
                 or whose case ends because its row left or it was stopped,
                 and `ctx.undo()` declares it too.
    undo_args    `(args, result) -> undo args`, from the effect's args and what
                 its body returned. Default: the effect's own args.
    update       the action that changes a maintained effect to new args in
                 place, called with the new args when a case maintains the same
                 business key with other args. Without it, the old args are
                 undone and the new ones done. Needs `undo=`. It returns what
                 this action returns: its result becomes the effect's, which a
                 later update or undo is built from.
    update_args  `(new args, prior result) -> update args`, from the new args and
                 what the replaced effect returned (the original effect's result,
                 or the previous update's), to address the object that effect
                 made. Default: the new args. Needs `update=`.
    changes     the view fields this action's effects change, as Changes.
                 Metadata only, nothing is predicted: a workflow body that reads
                 one of them outside a step or iteration, in a run that declares
                 an effect changing it for the same row, fails with UsageError.
    description  what the effect does, for a model that is offered the action
                 (`mz_workflows.agents.Maintain`, `Commit`).
    detail       args fields the effect carries that are no part of what it is: a
                 reason, a note, the wording of a message. Two declarations that
                 differ only in detail fields are one effect. The value it is
                 sent with stands: a later run that words a detail field
                 differently sends nothing, undoes nothing and updates nothing.
                 A key field cannot be detail, nor a budget's `per` field.
                 Adding or removing a detail field changes the ID of every
                 effect of the action, so the engine undoes and redoes the
                 ones live cases maintain: roll it out like a code change.

        @action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
                idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
                permanent=(CardDeclined,), undo=reverse,
                undo_args=lambda r, receipt: Reversal(order_id=r.order_id, receipt=receipt.id),
                changes=[Changes(payments, "order_id", "refunded_cents")])
        async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
            return await payments.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    """

    def wrap(fn: Callable[[Any, str], Any]) -> Action[Any, Any]:
        return Action(
            fn,
            name,
            key=key,
            args=args,
            settle=settle,
            idempotency=NotIdempotent() if idempotency is None else idempotency,
            retry=Retry() if retry is None else retry,
            budget=budget,
            permanent=permanent,
            retryable=retryable,
            on_conflict=on_conflict,
            undo=undo,
            undo_args=undo_args,
            update=update,
            update_args=update_args,
            changes=changes,
            description=description,
            detail=detail,
        )

    return wrap  # type: ignore[return-value]


class Observable(Generic[P, R]):
    """A read from an outside service such as a model or an API.

    An external read, declared with `@observable(...)` and called with `ctx.observe`. The
    body runs in the endpoint only when the case has no recorded answer for the
    call. Calling the observable runs its body directly, for tests."""

    # Copied from the decorated function by functools.update_wrapper.
    __name__: str
    __qualname__: str
    __wrapped__: Callable[..., Any]

    def __init__(
        self, fn: Callable[P, Any], name: str, *, version: str, retry: Retry, description: str | None = None
    ) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self.name = name
        self.version = version
        self.retry = retry
        self.description = description

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any:
        return self._fn(*args, **kwargs)

    @functools.cached_property
    def param_types(self) -> list[Any]:
        return _param_types(self._fn)

    @functools.cached_property
    def result_type(self) -> Any:
        return _hints(self._fn).get("return", _UNTYPED)

    def with_body(self, fn: Callable[P, Any]) -> Observable[P, R]:
        """A copy of this observable whose body is `fn`, for scripting it in tests. The copy
        keeps this observable's parameter and result types, whatever `fn` is annotated with."""
        _ = self.param_types, self.result_type  # Resolve from the original body before the copy swaps it.
        c = copy.copy(self)
        c._fn = fn
        return c

    def decl(self) -> ObservableDecl:
        return ObservableDecl(
            name=self.name,
            version=self.version,
            args_schema={"type": "array", "prefixItems": [json_schema(t) for t in self.param_types]},
            result_schema=json_schema(self.result_type),
            retry=self.retry.decl(),
        )

    def __repr__(self) -> str:
        return f"<observable {self.name}@{self.version}>"


class _ObservableDecorator(Protocol):
    """What `@observable(...)` gives back. It turns a function into an Observable."""

    @overload
    def __call__(self, fn: Callable[P, Awaitable[R]], /) -> Observable[P, R]: ...
    @overload
    def __call__(self, fn: Callable[P, R], /) -> Observable[P, R]: ...


def observable(
    name: str, *, version: str = "1", retry: Retry | None = None, description: str | None = None
) -> _ObservableDecorator:
    """Declares an observable: an external read a step makes with `ctx.observe`.

    The body is sync or async. Its parameters and return annotation define the
    arguments and result, which must be JSON-able. Observables must be safe to repeat:
    the body is retried on any exception except PermanentError, which records
    the error at once. Bump `version` when the body's behavior changes, so
    answers recorded by the old version stop being reused. `retry` defaults to
    Retry(), a single attempt. `description` says what the observable looks up, for a
    model that is offered it (`mz_workflows.agents`).

        @observable("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
        async def track(tracking_no: str) -> Tracking:
            return Tracking(status=await carrier.status(tracking_no))
    """

    def wrap(fn: Callable[..., Any]) -> Observable[Any, Any]:
        return Observable(fn, name, version=version, retry=Retry() if retry is None else retry, description=description)

    return wrap  # type: ignore[return-value]


Body = Callable[..., Any]


class StepFn(Generic[R]):
    """A part of a workflow that runs once. Its result is saved.

    A step of a workflow, as `@wf.step` returns it. The body runs it with
    `await ctx.step(fn, *args)`, inline as a sealed scope of the case.
    Calling it runs it directly, for tests: `await choose(ctx, ticket)`."""

    # Copied from the decorated function by functools.update_wrapper.
    __name__: str
    __qualname__: str
    __wrapped__: Callable[..., Any]

    def __init__(self, workflow: Workflow, fn: Callable[..., Any]) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self.workflow = workflow
        self.name = _step_name(fn)

    def __call__(self, ctx: Ctx, *args: Any) -> Any:
        return self._fn(ctx, *args)

    @functools.cached_property
    def param_types(self) -> list[Any]:
        return _param_types(self._fn)[1:]

    @functools.cached_property
    def result_type(self) -> Any:
        return _hints(self._fn).get("return", _UNTYPED)

    def __repr__(self) -> str:
        return f"<step {self.workflow.name}.{self.name}>"


class Workflow:
    """A job that runs once for each case.

        tickets = view("support.open_tickets", key="case_id", row=Ticket)
        wf = Workflow("refund", cases=tickets)

        @wf.run
        async def body(ctx: Ctx, ticket: Ticket) -> str:
            ...
            return "refunded"

    Cases come from a relation (`cases=`, a view keyed by the row key: one
    case for each stay of a row in it), from code (`Client.start`), or from a
    parent (`ctx.child`). The body re-runs from the top whenever something it
    read changes, and what it returns is the case's current outcome. A case
    ends when its row leaves the view (after `grace`), when `Client.stop` is
    called, or when the body returns `ctx.end(value)`. A row that comes back
    within `grace` resumes the same case, and one that comes back later starts
    a new case.

    `grace` is required with `cases=`: a case that ends because its row left
    undoes everything it maintains, so how long a row may be gone first is a
    choice the author writes, `timedelta(0)` included. `children` names the workflows this one may start with
    `ctx.child`. By default it is every other workflow served by the same
    endpoint.
    """

    def __init__(
        self,
        name: str,
        *,
        cases: View[Any] | None = None,
        grace: timedelta | None = None,
        children: Sequence[str | Workflow] | None = None,
    ) -> None:
        if grace and cases is None:
            raise UsageError(f"{name}: grace= needs cases=")
        if grace is None and cases is not None:
            raise UsageError(
                f"{name}: cases= needs grace=, how long a row may be gone before its case ends and undoes "
                f"what it maintains; write grace=timedelta(0) to end it at once"
            )
        if grace is None:
            grace = timedelta(0)
        if grace < timedelta(0):
            raise UsageError(f"{name}: grace= must not be negative")
        self.name = name
        self.cases = cases
        self.grace = grace
        self._children = None if children is None else [c if isinstance(c, str) else c.name for c in children]
        self._bodies: list[Body] = []
        self.steps: dict[str, StepFn[Any]] = {}
        # Set only on the virtual workflows the SDK derives (checks and undos).
        self._check: CheckDecl | None = None
        self._undo_of: UndoDecl | None = None
        self._origin: Workflow | None = None

    def __repr__(self) -> str:
        return f"<workflow {self.name}>"

    @property
    def origin(self) -> Workflow:
        """The workflow whose steps this one runs: itself, or for a stand-in that runs one step alone
        (`run_step`), the step's workflow."""
        return self._origin or self

    @property
    def is_check(self) -> bool:
        return self._check is not None

    @property
    def seals(self) -> bool:
        """Whether a case can end with `ctx.end`. A check or undo case re-runs
        for as long as it exists."""
        return self._check is None and self._undo_of is None

    def run(self, fn: Callable[[Ctx, Any], Any]) -> Callable[[Ctx, Any], Any]:
        """`@wf.run`: declares the body, `async def body(ctx, input) -> output`.
        Its annotation of `input` is the type the case input is validated into:
        the `cases` row, or the input a parent or `Client.start` gave. With
        `cases=` and no annotation, the input is the view's row model. Its return
        value is the case's current outcome, and `ctx.end(value)` ends the case
        with `value` as its result. Both must be JSON-able. A workflow has exactly
        one body: Endpoint raises UsageError otherwise. Returns `fn`."""
        self._bodies.append(fn)
        return fn

    @property
    def body(self) -> Body:
        """The one body. Raises UsageError when there is none, or more than one."""
        if len(self._bodies) != 1:
            raise UsageError(
                f"workflow {self.name} must have exactly one @{self.name}.run body, found {len(self._bodies)}"
            )
        return self._bodies[0]

    @property
    def input_type(self) -> Any:
        types = _param_types(self.body)
        if len(types) > 1 and types[1] is not _UNTYPED:
            return types[1]
        return self.cases.row if self.cases is not None else _UNTYPED

    def step(self, fn: Callable[..., Any]) -> StepFn[Any]:
        """`@wf.step`: declares a step, `async def fn(ctx, *args) -> T`, which the
        body runs with `await ctx.step(fn, *args)`. A step is a sealed scope of
        the case: live while it runs, re-running when what it read changes, and
        fixed once it returns. Its args and return value must be JSON-able, and its parameter
        annotations are the types its args are validated into.

            @wf.step
            async def choose(ctx: Ctx, t: Ticket) -> Remedy:
                return await ctx.observe(decide, t)

        Raises UsageError if a step of this name is already declared."""
        if _step_name(fn) in self.steps:
            raise UsageError(f"{self.name}: step {_step_name(fn)} declared twice")
        s: StepFn[Any] = StepFn(self, fn)
        self.steps[s.name] = s
        return s

    def case_view(self) -> ViewDecl | None:
        """The case relation as a view declaration, with the columns cases carry."""
        return None if self.cases is None else self.cases.decl()

    def children(self, served: Sequence[Workflow]) -> list[str]:
        if self._children is not None:
            return list(self._children)
        return [w.name for w in served if w is not self]

    def decl(
        self,
        *,
        actions: Sequence[Action[Any, Any]],
        observables: Sequence[Observable[..., Any]],
        children: Sequence[str],
    ) -> WorkflowDecl:
        _ = self.body
        cv = self.cases
        cases = None if cv is None else CasesDecl(relation=cv.relation, key=cv.key, columns=list(cv.columns))
        if self.is_check:
            actions, observables, children = (), (), ()
        return WorkflowDecl(
            name=self.name,
            cases=cases,
            grace_ms=ms(self.grace),
            check=self._check,
            undo=self._undo_of,
            uses=WorkflowUses(
                actions=[a.name for a in actions],
                observables=[t.name for t in observables],
                children=list(children),
            ),
        )
