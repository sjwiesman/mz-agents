"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Concatenate,
    Protocol,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same
from mz_workflows.sdk.policy import NO_RULES, Observable, Place, RuleSet, integer, milliseconds, receipt_type
from mz_workflows.sdk.rules import (
    EXPIRED,
    FACT,
    MOST,
    Compiled,
    Counter,
    Move,
    Pool,
    Row,
    Rule,
    Take,
    allocation_policy,
    call_policy,
    decision_policy,
    sample,
    sources,
)
from mz_workflows.sdk.spans import Iteration, signature

if TYPE_CHECKING:
    from mz_workflows.agents import Adapter, Agent, Limits, Model, Run, Tool, Turn
    from mz_workflows.sdk.worker import Ctx, HelperCtx, Proposal, ReadCtx

DEFAULT_TIMEOUT = timedelta(seconds=10)

_LIVE = object()
# An integer field that a rule can use at the moment the engine decides.
Live = Annotated[int, _LIVE]


def encode(schema: TypeAdapter[Any], value: Any) -> str:
    """Reject lossy JSON conversions before they can change the reuse key."""
    typed = schema.validate_python(value, strict=True)
    raw = schema.dump_json(typed, warnings="error")
    decoded = schema.validate_json(raw, strict=True)
    if not same(schema.dump_python(typed), schema.dump_python(decoded)):
        raise ValueError("value does not round-trip through the declared schema")
    return raw.decode()


def shape(of: TypeAdapter[Any] | type[BaseModel]) -> Any:
    """The JSON schema without its descriptions, so that rewording a docstring is not a new deployment."""
    return undescribed(of.json_schema() if isinstance(of, TypeAdapter) else of.model_json_schema())


def undescribed(schema: Any) -> Any:
    if isinstance(schema, list):
        return [undescribed(part) for part in schema]
    if not isinstance(schema, dict):
        return schema
    kept = {}
    for key, value in schema.items():
        if key in ("properties", "patternProperties", "$defs"):
            # The keys inside are names of fields and models. A field can be called description.
            kept[key] = {name: undescribed(part) for name, part in value.items()}
        elif key in ("const", "default", "enum", "examples", "discriminator"):
            kept[key] = value
        elif key != "description":
            kept[key] = undescribed(value)
    return kept


@dataclass(frozen=True)
class View[M: BaseModel]:
    name: str
    key: str
    model: type[M]
    readiness: str | None = None
    fields: tuple[str, ...] = ()

    def live(self, key: str) -> Row:
        """The row's live fields when the engine decides, which may differ from what the worker read."""
        return Row(self, key, self.fields)


class EffectFailed(Exception):
    """A definitive action refusal. The requested write did not occur."""


class EffectUnknown(Exception):
    """An action may or may not have happened, for example because its request timed out.

    This is not an EffectFailed, so code that tries something else after a failure does not run.
    A workflow that does not catch it pauses until somebody settles the outcome, and then goes on
    from the same call. Raise it in a lookup that cannot tell.
    """


@dataclass(frozen=True)
class ActionCtx:
    """The provider deduplication ID, declaring workflow row and business key."""

    id: str
    owner: str
    key: str


def handler(body):
    """Normalize an optional leading context and validate the public signature."""
    params = list(inspect.signature(body).parameters.values())
    hints = get_type_hints(body)
    if (
        not inspect.iscoroutinefunction(body)
        or "return" not in hints
        or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty or p.name not in hints for p in params)
    ):
        raise ValueError("expected an annotated async handler with required positional arguments")
    types = tuple(hints[p.name] for p in params)
    contextual = types[:1] == (ActionCtx,)

    async def invoke(ctx, *args):
        return await (body(ctx, *args) if contextual else body(*args))

    return invoke, types[int(contextual) :], receipt_type(hints["return"])


@dataclass(eq=False)
class Action[T, R]:
    name: str
    key: Callable[[T], str]
    body: Callable[..., Coroutine[Any, Any, R]] | None
    payload: TypeAdapter[T]
    result: TypeAdapter[R]

    timeout_ms: int
    rules: RuleSet = NO_RULES
    types: tuple[Any, Any] | None = None
    updater: Callable | None = None
    remover: Callable | None = None
    compensator: Callable | None = None
    finder: Callable | None = None
    lookup_ms: int = 0
    inverse_of: Action | None = None
    applied_by: Action | None = None

    @property
    def local(self) -> bool:
        """The engine carries out an allocation itself, so it has no handler. Neither does its inverse."""
        return self.inverse_of.local if self.inverse_of else self.body is None

    async def invoke(self, ctx: ActionCtx, target: T | None, previous: T | None, receipt: R | None):
        if self.local or self.body is None:
            raise ValueError("the engine carries out allocations")
        if target is None:
            if not self.remover:
                raise ValueError("missing undo handler")
            return await self.remover(ctx, receipt)
        if previous is not None:
            if not self.updater:
                raise ValueError("missing update handler")
            return await self.updater(ctx, receipt, target)
        return await self.body(ctx, target)

    def _attach(self, field: str, body):
        if self.types is None or getattr(self, field) is not None:
            raise ValueError("invalid or duplicate action handler")
        target, receipt = self.types
        call, args, result = handler(body)
        expected = {"updater": ((receipt, target), receipt), "finder": ((target,), receipt)}.get(
            field, ((receipt,), type(None))
        )
        if (args, result) != expected:
            raise ValueError(f"expected {field} signature {expected}")
        setattr(self, field, call)
        return body

    def update(self, body):
        return self._attach("updater", body)

    def undo(self, body):
        return self._attach("remover", body)

    def compensate(self, body):
        return self._attach("compensator", body)

    def lookup(self, *, every: timedelta = timedelta(seconds=30)):
        """Register a handler that finds out what became of a request with an unknown outcome.

        It takes an ActionCtx whose id is the one that the request was sent with, and the target.
        Return the receipt if the action happened. Raise EffectFailed only if it did not and never
        will. Raise EffectUnknown to be asked again. The engine waits this long before each attempt.
        """
        wait = milliseconds(every, minimum=1)

        def register(body):
            self._attach("finder", body)
            self.lookup_ms = wait
            return body

        return register

    def identify(self, raw: str) -> tuple[T, str]:
        value = self.payload.validate_json(raw, strict=True)
        if value is None or encode(self.payload, value) != raw:
            raise ValueError("invalid target")
        key = self.key(value)
        if not isinstance(key, str) or not key:
            raise ValueError("action keys must be nonempty text")
        return value, key

    def bind(self, raw: str) -> tuple[str, str, T]:
        value, key = self.identify(raw)
        return digest("resource", [self.name, key]), key, value

    def outcome(self, clearing: bool) -> TypeAdapter:
        return TypeAdapter(type(None)) if clearing else self.result


@dataclass(frozen=True, kw_only=True)
class Page:
    """Bind a result vector positionally to one bounded list of keyed driver records."""

    items: str
    key: str
    limit: int

    def element(self, driver: View, result: Any) -> TypeAdapter[Any]:
        integer(self.limit, minimum=1)
        field = driver.model.model_fields.get(self.items)
        records = field.annotation if field else None
        if get_origin(records) is not list or not get_args(records):
            raise ValueError("final page requires a list of driver records")
        model = get_args(records)[0]
        if not isinstance(model, type) or not issubclass(model, BaseModel):
            raise ValueError("final page items must be models")
        key = model.model_fields.get(self.key)
        if not key or key.annotation is not str:
            raise ValueError("final page requires a text key field")
        if get_origin(result) is not list or not get_args(result):
            raise ValueError("final page requires a typed list result")
        return TypeAdapter(get_args(result)[0])


@dataclass(eq=False)
class Loop[S, I]:
    """A step that repeats until it returns Stop. A loop that acts can only run inside a workflow."""

    name: str
    body: Callable[..., Awaitable[Iteration[S]]]
    state: TypeAdapter[S]
    inputs: TypeAdapter[I]
    uses: Uses
    acts: bool = False
    maintained: tuple[Action, ...] = ()
    committed: tuple[Action, ...] = ()

    @property
    def contract(self) -> list:
        """What the runtime and its workers must agree on."""
        signature = getattr(self.body, "signature", None)
        return [self.name, shape(self.state), shape(self.inputs), signature]


@dataclass
class Uses:
    """What a function may read or call, sorted by how the engine tracks it.

    Listing a loop brings what the loop itself uses, because its steps run with the grants of
    the function around it.
    """

    reads: dict[str, View | Function] = field(default_factory=dict)
    calls: dict[str, Function] = field(default_factory=dict)
    observes: dict[str, Observable] = field(default_factory=dict)
    loops: dict[str, Loop] = field(default_factory=dict)

    def include(self, other: Uses):
        self.reads |= other.reads
        self.calls |= other.calls
        self.observes |= other.observes
        self.loops |= other.loops


@dataclass(eq=False)
class Function:
    name: str
    body: Callable[..., Any]
    driver: View | None
    reads: tuple[View | Function, ...]
    calls: tuple[Function, ...]
    observes: tuple[Observable, ...]
    loops: dict[str, Loop]
    args: TypeAdapter[Any]
    result: TypeAdapter[Any]

    maintained: tuple[Action, ...] = ()
    committed: tuple[Action, ...] = ()
    final: bool | Page = False
    element: TypeAdapter[Any] | None = None
    rules: RuleSet = NO_RULES
    # An agent that acts runs as this loop of the workflow that calls it.
    step: Loop | None = None

    @property
    def compensating(self) -> bool:
        return any(a.inverse_of is not None for a in self.committed)

    def allows(self, action: Action, kind: str) -> bool:
        if kind == "maintain":
            return action in self.maintained
        return kind == "commit" and action in self.committed

    @property
    def source(self) -> str:
        return "@" + self.name

    def inputs(self) -> dict[str, View | Function]:
        return {v.name if isinstance(v, View) else v.source: v for v in self.reads}

    def allows_pending(self, source: str, accept: str, release: Iterable[str], timeout_ms: int | None = None) -> bool:
        """Only a single final result can wait on a declared view with a text outcome.

        A review that can time out needs a result to release for the label expired.
        """
        view = self.inputs().get(source)
        return (
            self.final is True
            and isinstance(view, View)
            and (field := view.model.model_fields.get("outcome")) is not None
            and field.annotation is str
            and isinstance(accept, str)
            and bool(accept.strip())
            and all(isinstance(k, str) and k.strip() and k != accept for k in release)
            and (timeout_ms is None or (type(timeout_ms) is int and 0 < timeout_ms <= MOST and EXPIRED in release))
        )

    def arguments(self, raw: str) -> tuple:
        if self.driver:
            return (self.driver.model.model_validate_json(raw, strict=True),)
        return self.args.validate_json(raw, strict=True)


class Helper[**P, R](Function):
    """Reusable read-only logic. Equal calls share one answer."""

    if TYPE_CHECKING:
        body: Callable[Concatenate[Any, P], Awaitable[R]]


class Workflow[R](Function):
    """A result for each row of a view that stays current."""

    if TYPE_CHECKING:

        def _produces(self) -> R: ...


class Decision[R](Function):
    """A result for each row of a view that is decided once."""

    if TYPE_CHECKING:

        def _produces(self) -> R: ...


class Decide[M](Protocol):
    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], Proposal[R]]) -> Decision[R]: ...
    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], R]) -> Decision[R]: ...


type Use = View | Function | Observable | Loop


def result_type(annotation: Any) -> Any:
    """A decision returns its result directly or inside a Proposal."""
    from mz_workflows.sdk.worker import Proposal

    if get_origin(annotation) is Proposal:
        return get_args(annotation)[0]
    if get_origin(annotation) in (Union, UnionType):
        members = dict.fromkeys(result_type(member) for member in get_args(annotation))
        return Union[tuple(members)]  # noqa: UP007
    return annotation


class App:
    def __init__(self, build: str):
        if not build:
            raise ValueError("a build is required")
        self.build = build
        self.views: dict[str, View] = {}
        self.pools: dict[str, Pool] = {}
        self.samplers: dict[str, Observable[..., int]] = {}
        self.counters: dict[str, Counter] = {}
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}
        self.loops: dict[str, Loop] = {}

    def view[M: BaseModel](self, name: str, key: str, model: type[M], *, readiness: str | None = None) -> View[M]:
        """Declare a view. A rule can use the fields annotated Live at the moment the engine decides."""
        # The engine calls a live field view.field/key, and the prefix before a colon marks an undo.
        if not name or name[0] == "@" or "/" in name or ":" in name or name in self.views or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        fields = tuple(k for k, info in model.model_fields.items() if any(m is _LIVE for m in info.metadata))
        for column in fields:
            self._whole(model, column)
        view = View(name, key, model, readiness, fields)
        self.views[name] = view
        return view

    @staticmethod
    def _whole(model: type[BaseModel], name: str):
        info = model.model_fields.get(name)
        if name.startswith("_") or info is None or info.annotation is not int:
            raise ValueError(f"{name} must be an integer field of the view")

    def _name(self, name: str):
        if not name or "/" in name or ":" in name or name in self.pools or name in self.counters:
            raise ValueError(f"invalid or duplicate pool or counter: {name}")

    def pool(
        self,
        name: str,
        *,
        over: View | Observable[..., int] | None = None,
        limit: str | int = 0,
        price: str | None = None,
        window: timedelta | None = None,
        reusable: bool = False,
    ) -> Pool:
        """Declare something that can run out.

        The limit is a number, or a field of the view in over that is read at the pool's key.
        A pool without a limit starts empty. What a request takes comes back after window,
        or as soon as the request ends if the pool is reusable.

        If over is an observable, the engine calls it with the pool's key to learn how much
        there is, and counts again after each purchase. Such a pool takes no other options.
        """
        self._name(name)
        if isinstance(over, Observable):
            self._sampled(over)
            if limit or price or window or reusable:
                raise ValueError("a sampled pool takes no other options")
            self.pools[name] = Pool(name, sampled=True)
            self.samplers[name] = over
            return self.pools[name]
        window_ms = milliseconds(window)
        if reusable and window_ms:
            raise ValueError("a pool is reusable or has a window")
        if over is not None and self.views.get(over.name) is not over:
            raise ValueError("unknown view")
        fields = [f for f in (limit, price) if isinstance(f, str)]
        if over is not None:
            if not fields:
                raise ValueError("a pool over a view needs a limit or price field")
            for column in fields:
                self._whole(over.model, column)
                if column not in over.fields:
                    raise ValueError(f"annotate {column} as Live in the model of {over.name}")
        if isinstance(limit, int):
            integer(limit)
        self.pools[name] = Pool(name, over, limit, price, window_ms, reusable)
        return self.pools[name]

    def counter(self, name: str, *, window: timedelta | None = None) -> Counter:
        """Declare something to count. Each addition lasts for the window, or forever."""
        self._name(name)
        self.counters[name] = Counter(name, milliseconds(window))
        return self.counters[name]

    def _sampled(self, over: Observable):
        if self.observables.get(over.name) is not over:
            raise ValueError("expected a registered observable")
        if over.ttl_ms is None or over.rules.policy is not None:
            raise ValueError("a sampled pool needs an observable with a TTL and no rules")
        hints = get_type_hints(over.body)
        args = tuple(hints[k] for k in inspect.signature(over.body).parameters)
        if args != (str,) or hints["return"] is not int:
            raise ValueError("a sampled pool needs an observable that maps (key: str) to int")

    def call_policy(self, call: Action | Observable, *args: Any, release: bool = False) -> Compiled | None:
        """Evaluate the rules of one exact provider call."""
        rules = call.rules
        if rules.policy is None:
            return None
        firm = isinstance(call, Action)
        return call_policy(self._own(rules.policy(*args)), **rules.line, release=release, firm=firm)

    def decision_policy(self, fn: Function, raw: str, accept: str = "", release: Iterable[str] = ()) -> Compiled | None:
        """Evaluate the rules of one final decision. The labels name the ways a review can end."""
        rules = fn.rules
        if rules.policy is None:
            return None
        (driver,) = fn.arguments(raw)
        found = self._own(rules.policy(driver))
        return decision_policy(found, accept=accept, release=release, wait=rules.wait, **rules.line)

    def allocation_policy(self, action: Action, target: Any) -> Compiled:
        """Evaluate the rules of one exact allocation."""
        rules = action.rules
        assert rules.policy
        found = self._own(rules.policy(target), sampled=True)
        policy = allocation_policy(found, wait=rules.wait, **rules.line)
        taken = [rule.pool for rule in found if isinstance(rule, Take)]
        added = [rule.source for rule in found if isinstance(rule, Move)]
        sampled = {pool.sampled for pool in taken} | {True for pool in added if isinstance(pool, Pool) and pool.sampled}
        if sampled and sampled != {action.applied_by is not None}:
            raise ValueError("sampled pools require applied_by and cannot mix with other pools")
        counted = {t.name for t in policy.terms if t.part == FACT and t.name.startswith("@")}
        if counted - {sample(rule.pool.name, rule.key) for rule in found if isinstance(rule, Take)}:
            raise ValueError("take from a sampled pool to learn its count")
        return policy

    def _own(self, rules: Iterable[Rule], *, sampled: bool = False) -> list[Rule]:
        """Check that the rules read and change what belongs to this app. Another app may use the same names.

        Only an allocation makes the engine count a sampled pool. Others would wait for a count forever.
        """
        rules = list(rules)
        known = {id(source) for part in (self.pools, self.counters, self.views) for source in part.values()}
        for source in sources(rules):
            if id(source) not in known:
                raise ValueError(f"unknown pool, counter or view: {source.name}")
            if isinstance(source, Pool) and source.sampled and not sampled:
                raise ValueError(f"only an allocation can use a sampled pool: {source.name}")
        return rules

    def allocation[T](
        self,
        *,
        key: Callable[[Any], str] | None = None,
        applied_by: Action | None = None,
        wait: bool = False,
        place: Place | None = None,
    ) -> Callable[[Callable[[T], Iterable[Rule]]], Action[T, T]]:
        """Register the rules of something the engine sets aside itself.

        If a pool is short the allocation fails, or waits if wait is set. A failed hold is
        tried again when the numbers it reads change. place applies while it waits. An
        allocation with applied_by takes its key from the provider action that will use what
        was set aside.
        """
        if applied_by is not None:
            if (
                key is not None
                or self.actions.get(applied_by.name) is not applied_by
                or applied_by.types is None
                or applied_by.remover
                or applied_by.compensator
                or applied_by.updater
            ):
                raise ValueError("expected one unpaired, commit-only provider and no separate key")
            key = applied_by.key

        def register(body) -> Action:
            name = body.__name__
            params = list(inspect.signature(body).parameters.values())
            hints = get_type_hints(body)
            if (
                not name.isidentifier()
                or name in self.actions
                or not callable(key)
                or len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or params[0].default is not inspect.Parameter.empty
                or params[0].name not in hints
            ):
                raise ValueError("expected a unique synchronous allocation with one typed target")
            payload = hints[params[0].name]
            if applied_by and any(a.applied_by is applied_by for a in self.actions.values()):
                raise ValueError("a provider can apply only one allocation")
            if applied_by and (not applied_by.types or applied_by.types[0] != payload):
                raise ValueError("allocation and provider must take the same target")
            target = TypeAdapter(payload)
            rules = RuleSet.of(body, place, wait)
            action = Action(name, key, None, target, target, 0, rules, applied_by=applied_by)
            self.actions[name] = action
            return action

        return register

    def observable[**P, R](
        self,
        *,
        version: str = "1",
        ttl: timedelta | None = None,
        timeout: timedelta = DEFAULT_TIMEOUT,
        rules: Callable[..., Iterable[Rule]] | None = None,
        place: Place | None = None,
    ) -> Callable[[Callable[P, Awaitable[R]]], Observable[P, R]]:
        """Register a read-only provider call.

        rules takes the same arguments as the call. The call waits until they all pass, in
        the place that place gives it. An answer is read again after ttl, or never.
        """
        policy = RuleSet.of(rules, place)
        ttl_ms = None if ttl is None else milliseconds(ttl, minimum=1)
        timeout_ms = milliseconds(timeout, minimum=1)
        if not version:
            raise ValueError("observations require a version")

        def register(body) -> Observable:
            name = body.__name__
            if name in self.observables or not inspect.iscoroutinefunction(body):
                raise ValueError("expected a unique async observation")
            params = list(inspect.signature(body).parameters.values())
            if any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params):
                raise ValueError("expected required positional arguments")
            hints = get_type_hints(body)
            types = tuple(hints[p.name] for p in params)
            schema = TypeAdapter(tuple[types])  # ty: ignore[invalid-type-form]
            obs = Observable(
                name,
                body,
                version,
                schema,
                TypeAdapter(receipt_type(hints["return"])),
                ttl_ms,
                timeout_ms,
                policy,
            )
            self.observables[name] = obs
            return obs

        return register

    def action(
        self,
        *,
        key: Callable[[Any], str],
        timeout: timedelta = DEFAULT_TIMEOUT,
        rules: Callable[..., Iterable[Rule]] | None = None,
        place: Place | None = None,
    ):
        """Register an external write. rules takes its target. rules and place work as for observable.

        A failed require also refuses the action. That is final for a commit, and a hold is tried
        again when the numbers change.

        If the handler times out or raises anything but EffectFailed, nobody knows whether the
        write happened. The engine then sends nothing more for this key until the outcome is
        settled, by a lookup handler or by a row in mw.settlements.
        """
        policy = RuleSet.of(rules, place)
        timeout_ms = milliseconds(timeout, minimum=1)

        def register(body) -> Action:
            name = body.__name__
            create, args, result = handler(body)
            if not name.isidentifier() or name in self.actions or not callable(key) or len(args) != 1:
                raise ValueError("expected a unique async action with one target")

            action = Action(
                name,
                key,
                create,
                TypeAdapter(args[0]),
                TypeAdapter(result),
                timeout_ms,
                policy,
                (args[0], result),
            )
            self.actions[name] = action
            return action

        return register

    def workflow[M: BaseModel, R](
        self,
        *,
        over: View[M],
        uses: Iterable[Use] = (),
        maintain: Iterable[Action] = (),
        commit: Iterable[Action] = (),
    ) -> Callable[[Callable[[Ctx, M], Awaitable[R]]], Workflow[R]]:
        """Register a workflow with one result for each row of the view. The result stays current.

        uses lists every view, result, helper, observable and loop the body reads or calls.
        maintain and commit list every action it can take, including those its loops take.
        """
        maintain, commit = tuple(maintain), tuple(commit)
        if any(a.inverse_of for a in (*maintain, *commit)):
            raise ValueError("compensation requires a saga")
        return self._register(Workflow, over, uses, maintain, commit)

    def decision[M: BaseModel](
        self,
        *,
        over: View[M],
        uses: Iterable[View | Decision] = (),
        rules: Callable[[M], Iterable[Rule]] | None = None,
        wait: bool = False,
        place: Place | None = None,
        page: Page | None = None,
    ) -> Decide[M]:
        """Register a synchronous function that decides each row of the view once and for all.

        Return the value, or a Proposal if the rules or a reviewer have a say. rules takes the
        row. The engine tests them when it decides, and publishes the otherwise result if one
        fails.

        If a pool is short the decision fails, or waits if wait is set. A failed wait_for
        always waits. The engine keeps the result while it waits, and the worker runs again
        only if something it read changes. That does not lose its place in line.
        """
        policy = RuleSet.of(rules, place, wait)
        if page is not None and not isinstance(page, Page):
            raise ValueError("expected a Page")
        if rules is not None:
            if page is not None or not inspect.isfunction(rules):
                raise ValueError("rules require a function on a decision without a page")
            params = list(inspect.signature(rules).parameters.values())
            if (
                len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or get_type_hints(rules).get(params[0].name) is not over.model
            ):
                raise ValueError("rules must take the declared driver")
        return self._register(Decision, over, uses, final=page or True, rules=policy)

    def saga(self, *, over: View, actions):
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def helper[**P, R](
        self, *, uses: Iterable[Use] = ()
    ) -> Callable[[Callable[Concatenate[HelperCtx, P], Awaitable[R]]], Helper[P, R]]:
        """Register read-only logic that workflows and other helpers can call."""
        return self._register(Helper, None, uses)

    def loop[C, S, I](
        self, *, uses: Iterable[Use] = ()
    ) -> Callable[[Callable[[C, int, S, I], Awaitable[Iteration[S]]]], Loop[S, I]]:
        """Register a step (ctx, i, state, inputs) that returns Continue or Stop.

        Ask for HelperCtx in a loop that only reads. Ask for Ctx in one that maintains or
        commits. Only a workflow can use that one, and it lists the actions itself.
        """
        granted = self._uses(uses)

        def register(body) -> Loop:
            name, acts = body.__name__, self._acts(body, 2)
            if name in self.loops:
                raise ValueError(f"duplicate loop: {name}")
            if any(loop.acts for loop in granted.loops.values()) and not acts:
                raise ValueError("a loop that uses one that acts must ask for Ctx")
            state, inputs = signature(body)
            self.loops[name] = Loop(name, body, state, inputs, granted, acts)
            return self.loops[name]

        return register

    def model(
        self,
        name: str,
        adapter: Adapter,
        *,
        rules: Callable[[Turn], Iterable[Rule]] | None = None,
        timeout: timedelta | None = None,
        place: Place | None = None,
    ) -> Model:
        """Register a model that agents can share.

        rules takes a Turn, which has the account, the agent and the most tokens the call can
        use. All agents with this model share its rules. The timeout is two minutes by default.
        """
        from mz_workflows.agents.model import MODEL_TIMEOUT, register_model

        return register_model(self, name, adapter, rules, timeout or MODEL_TIMEOUT, place)

    @overload
    def tool[T](self, *, proposes: Action[T, Any]) -> Callable[[Callable[..., T]], Tool]: ...
    @overload
    def tool(
        self, *, uses: Iterable[Use] = (), maintain: Iterable[Action] = (), commit: Iterable[Action] = ()
    ) -> Callable[[Callable[..., Any]], Tool]: ...
    def tool(self, *, uses=(), maintain=(), commit=(), proposes=None) -> Any:
        """Let a model call this function.

        Its parameters can start with ctx and then case. The model never sees those two. It
        fills in the rest from their annotations, and the docstring tells it when to call.

        A tool that lists actions takes Ctx and carries them out during the run. The model hears
        the receipt or the failure. A tool with uses takes HelperCtx and reads. A tool with
        proposes returns a target for that action, and the workflow decides what to do with it.
        """
        from mz_workflows.agents.tools import build_tool

        return lambda body: build_tool(body, uses, maintain, commit, proposes)

    @overload
    def agent[M: BaseModel, T: BaseModel](
        self,
        name: str,
        *,
        over: View[M],
        prompt: Callable[[M], str],
        model: Model,
        output: type[T],
        instructions: str,
        tools: Sequence[Tool] = (),
        maintain: Sequence[Action] = (),
        commit: Sequence[Action] = (),
        account: Callable[[M], str] | None = None,
        limits: Limits | None = None,
    ) -> Workflow[Run[T]]: ...
    @overload
    def agent[B: BaseModel, T: BaseModel](
        self,
        name: str,
        *,
        case: type[B],
        model: Model,
        output: type[T],
        instructions: str,
        tools: Sequence[Tool] = (),
        account: Callable[[B], str] | None = None,
        limits: Limits | None = None,
    ) -> Agent[B, T]: ...
    def agent(
        self,
        name: str,
        *,
        model: Model,
        output: Any,
        instructions: str,
        over: View | None = None,
        prompt: Any = None,
        case: Any = None,
        tools: Sequence[Tool] = (),
        maintain: Sequence[Action] = (),
        commit: Sequence[Action] = (),
        account: Any = None,
        limits: Limits | None = None,
    ) -> Any:
        """Register an agent.

        With over it is a workflow. Each row of the view gets a run that stays current, and
        prompt turns the row into the question. maintain and commit list every action its tools
        can take.

        With case it is a function. Run it with ctx.call(agent, case, prompt) from a workflow
        that lists it in uses=. If its tools act, that workflow lists their actions.

        account says who pays, for the rules of the model.
        """
        from mz_workflows.agents.agent import register_agent

        return register_agent(
            self,
            name,
            model=model,
            output=output,
            instructions=instructions,
            over=over,
            prompt=prompt,
            case=case,
            tools=tools,
            maintain=maintain,
            commit=commit,
            account=account,
            limits=limits,
        )

    @staticmethod
    def _acts(body: Callable, most: int) -> bool:
        """Check the context a function asks for. Each kind of context has more access than the last."""
        target = body if inspect.isroutine(body) else type(body).__call__
        first = next(iter(inspect.signature(body).parameters), None)
        access = getattr(get_type_hints(target).get(first or ""), "access", None)
        if access is not None and access > most:
            raise ValueError(f"{getattr(body, '__name__', body)} asks for a context with more access than it can have")
        return access == 2

    def _uses(self, uses: Iterable[Use]) -> Uses:
        """Resolve every grant through this application. Another one may use the same names."""
        granted = Uses()
        for item in uses:
            if isinstance(item, Function) and item.step:
                item = item.step
            match item:
                case View():
                    known = self.views.get(item.name)
                    granted.reads[item.name] = item
                case Observable():
                    known = self.observables.get(item.name)
                    granted.observes[item.name] = item
                case Loop():
                    known = self.loops.get(item.name)
                    granted.loops[item.name] = item
                    granted.include(item.uses)
                case Function(driver=None):
                    known = self.functions.get(item.name)
                    granted.calls[item.name] = item
                case Function():
                    known = self.functions.get(item.name)
                    granted.reads[item.source] = item
                case _:
                    raise ValueError(f"cannot use {item!r}. Actions go in maintain= or commit=")
            if known is not item:
                raise ValueError(f"not registered with this app: {item.name}")
        return granted

    def _register(self, kind, driver, uses, maintain=(), commit=(), final: bool | Page = False, rules=NO_RULES):
        granted = self._uses(uses)
        if final and (
            granted.calls
            or granted.observes
            or granted.loops
            or any(not isinstance(v, View) and not v.final for v in granted.reads.values())
        ):
            raise ValueError("a decision can only use direct views and other decisions")
        if driver is None and any(loop.acts for loop in granted.loops.values()):
            raise ValueError("only a workflow can use a loop that acts")

        def register(body):
            name = body.__name__
            if name in self.functions or not name.isidentifier() or not callable(body):
                raise ValueError(f"invalid or duplicate function: {name}")
            if inspect.iscoroutinefunction(body) == bool(final):
                raise ValueError(f"{name}: a decision is a plain function and anything else is async")
            if driver is not None and self.views.get(driver.name) is not driver:
                raise ValueError("unknown driver")
            if any(a.remover is None and not a.local for a in maintain):
                raise ValueError("maintain requires an undo handler")
            for action in (*maintain, *commit):
                if self.actions.get(action.name) is not action:
                    raise ValueError("unregistered action")
            for loop in granted.loops.values():
                for option, needs, has in (
                    ("maintain", loop.maintained, maintain),
                    ("commit", loop.committed, commit),
                ):
                    if missing := [action.name for action in needs if action not in has]:
                        raise ValueError(f"{name} must list {', '.join(missing)} in {option}=, because {loop.name} can")
            self._acts(body, 0 if final else 2 if driver else 1)
            hints = get_type_hints(body)
            params = list(inspect.signature(body).parameters.values())
            if (
                "return" not in hints
                or not params
                or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params)
            ):
                raise ValueError("expected ctx and required positional arguments")
            if any(p.name not in hints for p in params[1:]):
                raise ValueError("expected annotated arguments")
            types = tuple(hints[p.name] for p in params[1:])
            if driver and types != (driver.model,):
                raise ValueError("workflow must take the declared driver model")
            result = result_type(hints["return"]) if final else hints["return"]
            fn = kind(
                name,
                body,
                driver,
                tuple(granted.reads.values()),
                tuple(granted.calls.values()),
                tuple(granted.observes.values()),
                granted.loops,
                TypeAdapter(tuple[types]),  # ty: ignore[invalid-type-form]  # Runtime positional schema.
                TypeAdapter(result),
                tuple(maintain),
                tuple(commit),
                final,
                final.element(driver, result) if isinstance(final, Page) else None,
                rules,
            )
            if any(a.local for a in (*maintain, *commit)):
                self.guard_sources(fn)
            self.functions[name] = fn
            return fn

        return register

    def guard_sources(self, root: Function) -> set[str]:
        """Enumerate every external input that can authorize a local settlement."""
        assert root.driver
        sources = {root.driver.name}
        pending, seen = [root], set()
        while pending:
            fn = pending.pop()
            if fn in seen:
                continue
            seen.add(fn)
            for view in fn.reads:
                if isinstance(view, Function) and view.final:
                    continue
                if not isinstance(view, View):
                    raise ValueError("allocations require direct views or final outputs, including in helpers")
                sources.add(view.name)
            if any(obs.ttl_ms is not None for obs in fn.observes):
                raise ValueError("allocations cannot depend on expiring observations")
            pending.extend(fn.calls)
        return sources

    def finalizers(self) -> list[tuple[str, str | None, str | None, int]]:
        return [
            (fn.name, page.items, page.key, page.limit) if isinstance(page, Page) else (fn.name, None, None, 1)
            for fn in self.functions.values()
            if (page := fn.final)
        ]

    def guarded_sources(self) -> set[str]:
        sources = set()
        for fn in self.functions.values():
            if fn.final or any(a.local for a in (*fn.maintained, *fn.committed)):
                sources.update(self.guard_sources(fn))
        return sources

    def applications(self) -> list[tuple[str, str]]:
        pairs = []
        for allocation in self.actions.values():
            provider = allocation.applied_by
            if provider:
                if provider.remover or provider.compensator or provider.updater:
                    raise ValueError("an application provider must remain commit-only")
                pairs.append((allocation.name, provider.name))
        return sorted(pairs)

    @property
    def manifest(self) -> str:
        views = [[v.name, v.key, shape(v.model), v.readiness, v.fields] for _, v in sorted(self.views.items())]
        functions = [
            [
                f.name,
                f.driver.name if f.driver else None,
                sorted(f.inputs()),
                sorted(c.name for c in f.calls),
                sorted(a.name for a in f.maintained),
                sorted(a.name for a in f.committed),
                sorted(o.name for o in f.observes),
                [
                    [k, shape(t.state), shape(t.inputs), getattr(t.body, "signature", None)]
                    for k, t in sorted(f.loops.items())
                ],
                shape(f.args),
                shape(f.result),
            ]
            for _, f in sorted(self.functions.items())
        ]
        actions = [
            [
                a.name,
                [bool(a.updater), bool(a.remover), bool(a.compensator), a.lookup_ms],
                a.inverse_of.name if a.inverse_of else None,
                shape(a.payload),
                shape(a.result),
                a.timeout_ms,
                a.rules.signature,
            ]
            for _, a in sorted(self.actions.items())
        ]
        observables = [
            [
                o.name,
                o.version,
                o.ttl_ms,
                o.timeout_ms,
                shape(o.args),
                shape(o.result),
                o.rules.signature,
            ]
            for _, o in sorted(self.observables.items())
        ]
        pools = [
            [p.name, p.over.name if p.over else None, p.limit, p.price, p.window_ms, p.reusable]
            for _, p in sorted(self.pools.items())
        ]
        samplers = sorted((name, o.name) for name, o in self.samplers.items())
        counters = [[c.name, c.window_ms] for _, c in sorted(self.counters.items())]
        manifest = [self.build, views, functions, actions, observables, pools, samplers, counters]
        local = sorted(a.name for a in self.actions.values() if a.local)
        if local:
            manifest.append(local)
        if pairs := self.applications():
            manifest.append(pairs)
        if contracts := self.finalizers():
            manifest.append(sorted(contracts))
            manifest.append(sorted((fn.name, fn.rules.signature) for fn in self.functions.values() if fn.rules.policy))
        return digest("json-v11", manifest)
