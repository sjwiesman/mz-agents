"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine, Iterable
from dataclasses import dataclass
from typing import Any, get_args, get_origin, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same
from mz_workflows.sdk.policy import NO_RULES, Observable, RuleSet, integer, receipt_type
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
from mz_workflows.sdk.spans import Transition

DEFAULT_TIMEOUT_MS = 10_000


def encode(schema: TypeAdapter[Any], value: Any) -> str:
    """Reject lossy JSON conversions before they can change the reuse key."""
    typed = schema.validate_python(value, strict=True)
    raw = schema.dump_json(typed, warnings="error")
    decoded = schema.validate_json(raw, strict=True)
    if not same(schema.dump_python(typed), schema.dump_python(decoded)):
        raise ValueError("value does not round-trip through the declared schema")
    return raw.decode()


@dataclass(frozen=True)
class View:
    name: str
    key: str
    model: type[BaseModel]
    readiness: str | None = None
    fields: tuple[str, ...] = ()

    def live(self, key: str) -> Row:
        """The row's live fields when the engine decides, which may differ from what the worker read."""
        return Row(self, key, self.fields)


class EffectFailed(Exception):
    """A definitive action refusal. The requested write did not occur."""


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
        expected = ((receipt, target), receipt) if field == "updater" else ((receipt,), type(None))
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
class FinalPage:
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
class Function:
    name: str
    body: Callable[..., Coroutine[Any, Any, Any]]
    driver: View | None
    reads: tuple[View | Function, ...]
    calls: tuple[Function, ...]
    observes: tuple[Observable, ...]
    loops: dict[str, Transition]
    args: TypeAdapter[Any]
    result: TypeAdapter[Any]

    maintained: tuple[Action, ...] = ()
    committed: tuple[Action, ...] = ()
    final: bool | FinalPage = False
    element: TypeAdapter[Any] | None = None
    rules: RuleSet = NO_RULES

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


class App:
    def __init__(self, build: str):
        if not build:
            raise ValueError("a build is required")
        self.build = build
        self.views: dict[str, View] = {}
        self.pools: dict[str, Pool] = {}
        self.samplers: dict[str, Observable[int]] = {}
        self.counters: dict[str, Counter] = {}
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}

    def view(
        self,
        name: str,
        key: str,
        model: type[BaseModel],
        *,
        readiness: str | None = None,
        live: Iterable[str] = (),
    ) -> View:
        """Declare a view. A rule can use its live fields at the moment the engine decides."""
        # The engine calls a live field view.field/key, and the prefix before a colon marks an undo.
        if not name or name[0] == "@" or "/" in name or ":" in name or name in self.views or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        fields = tuple(live)
        if len(set(fields)) != len(fields):
            raise ValueError("live names a field twice")
        for field in fields:
            self._whole(model, field)
        view = View(name, key, model, readiness, fields)
        self.views[name] = view
        return view

    @staticmethod
    def _whole(model: type[BaseModel], field: str):
        info = model.model_fields.get(field)
        if field.startswith("_") or info is None or info.annotation is not int:
            raise ValueError(f"{field} must be an integer field of the view")

    def _name(self, name: str):
        if not name or "/" in name or ":" in name or name in self.pools or name in self.counters:
            raise ValueError(f"invalid or duplicate pool or counter: {name}")

    def pool(
        self,
        name: str,
        *,
        over: View | Observable[int] | None = None,
        limit: str | int = 0,
        price: str | None = None,
        window_ms: int = 0,
        reusable: bool = False,
    ) -> Pool:
        """Declare something that can run out.

        The limit is a number, or a field of the view in over that is read at the pool's key.
        A pool without a limit starts empty. What a request takes comes back after window_ms,
        or as soon as the request ends if the pool is reusable.

        If over is an observable, the engine calls it with the pool's key to learn how much
        there is, and counts again after each purchase. Such a pool takes no other options.
        """
        self._name(name)
        if isinstance(over, Observable):
            self._sampled(over)
            if limit or price or window_ms or reusable:
                raise ValueError("a sampled pool takes no other options")
            self.pools[name] = Pool(name, sampled=True)
            self.samplers[name] = over
            return self.pools[name]
        integer(window_ms)
        if reusable and window_ms:
            raise ValueError("a pool is reusable or has a window")
        if over is not None and self.views.get(over.name) is not over:
            raise ValueError("unknown view")
        fields = [f for f in (limit, price) if isinstance(f, str)]
        if over is not None:
            if not fields:
                raise ValueError("a pool over a view needs a limit or price field")
            for field in fields:
                self._whole(over.model, field)
                if field not in over.fields:
                    raise ValueError(f"declare {field} in the live= fields of {over.name}")
        if isinstance(limit, int):
            integer(limit)
        self.pools[name] = Pool(name, over, limit, price, window_ms, reusable)
        return self.pools[name]

    def counter(self, name: str, *, window_ms: int = 0) -> Counter:
        """Declare something to count. Each addition lasts for window_ms, or forever."""
        self._name(name)
        integer(window_ms)
        self.counters[name] = Counter(name, window_ms)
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
        return call_policy(self._own(rules.policy(*args)), **rules.line, release=release)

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

    def allocation(
        self,
        *,
        key: Callable[[Any], str] | None = None,
        applied_by: Action | None = None,
        wait: bool = False,
        defer_ms: int = 0,
        reserve_after_ms: int | None = 0,
    ):
        """Register the rules of something the engine sets aside itself.

        If a pool is short the allocation fails, or waits if wait is set. A failed hold is
        tried again when the numbers it reads change. defer_ms and reserve_after_ms work as
        for observable and apply while it waits. An allocation with applied_by takes its key
        from the provider action that will use what was set aside.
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
            rules = RuleSet(body, defer_ms, reserve_after_ms, wait)
            action = Action(name, key, None, target, target, 0, rules, applied_by=applied_by)
            self.actions[name] = action
            return action

        return register

    def observable(
        self,
        *,
        version: str = "1",
        ttl_ms: int | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        rules: Callable[..., Iterable[Rule]] | None = None,
        defer_ms: int = 0,
        reserve_after_ms: int | None = 0,
    ):
        """Register a read-only provider call.

        rules takes the same arguments as the call. The call waits until they all pass. It
        lines up as if it arrived defer_ms later, and holds its place against later calls
        once it has waited reserve_after_ms. None never holds a place.
        """
        policy = RuleSet(rules, defer_ms, reserve_after_ms)
        if ttl_ms is not None:
            integer(ttl_ms, minimum=1)
        integer(timeout_ms, minimum=1)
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
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        rules: Callable[..., Iterable[Rule]] | None = None,
        defer_ms: int = 0,
        reserve_after_ms: int | None = 0,
    ):
        """Register an external write. rules, defer_ms and reserve_after_ms work as for observable."""
        policy = RuleSet(rules, defer_ms, reserve_after_ms)
        integer(timeout_ms, minimum=1)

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

    def workflow(
        self,
        *,
        over: View,
        reads=(),
        calls=(),
        maintain=(),
        commit=(),
        observes=(),
        loops=(),
        final: bool | FinalPage = False,
        rules: Callable[..., Iterable[Rule]] | None = None,
        wait: bool = False,
        defer_ms: int = 0,
        reserve_after_ms: int | None = 0,
    ):
        """Register a workflow with one result for each row of the view.

        rules takes the driver of a single final workflow. The engine tests them when it
        decides, and publishes the otherwise result if one fails.

        If a pool is short the decision fails, or waits if wait is set. A failed wait_for
        always waits. The engine keeps the result while it waits, and the worker runs again
        only if something it read changes. That does not lose its place in line. defer_ms and
        reserve_after_ms work as for observable. ctx.finalize can set a deadline.
        """
        policy = RuleSet(rules, defer_ms, reserve_after_ms, wait)
        maintain, commit = tuple(maintain), tuple(commit)
        if any(a.inverse_of for a in (*maintain, *commit)):
            raise ValueError("compensation requires a saga")
        if not isinstance(final, (bool, FinalPage)):
            raise ValueError("expected a boolean or FinalPage")
        if rules is not None:
            if final is not True or not inspect.isfunction(rules):
                raise ValueError("rules require a function on a single final workflow")
            params = list(inspect.signature(rules).parameters.values())
            if (
                len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or get_type_hints(rules).get(params[0].name) is not over.model
            ):
                raise ValueError("rules must take the declared driver")
        return self._register(over, reads, calls, observes, loops, maintain, commit, final, policy)

    def saga(self, *, over: View, actions):
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def compute(self, *, reads=(), calls=(), observes=(), loops=()):
        return self._register(None, reads, calls, observes, loops)

    def _register(self, driver, reads, calls, observes, loops, maintain=(), commit=(), final=False, rules=NO_RULES):
        reads, calls, observes, loops = tuple(reads), tuple(calls), tuple(observes), tuple(loops)
        if final and (
            calls
            or observes
            or loops
            or maintain
            or commit
            or any(not isinstance(v, View) and not (isinstance(v, Function) and v.final) for v in reads)
        ):
            raise ValueError("final workflows only support direct views and final outputs")

        def register(body) -> Function:
            name = body.__name__
            if name in self.functions or not name.isidentifier() or not inspect.iscoroutinefunction(body):
                raise ValueError(f"invalid or duplicate async function: {name}")
            if driver is not None and self.views.get(driver.name) is not driver:
                raise ValueError("unknown driver")
            # A named transition can bring its own observation dependencies.
            # Resolve every grant through this application, including implicit ones.
            models = (o for callback in loops for o in getattr(callback, "observes", ()))
            allowed = tuple(dict.fromkeys((*observes, *models)))
            if any(self.observables.get(o.name) is not o for o in allowed):
                raise ValueError("unregistered observation")
            if any(a.remover is None and not a.local for a in maintain):
                raise ValueError("maintain requires an undo handler")
            for action in (*maintain, *commit):
                if self.actions.get(action.name) is not action:
                    raise ValueError("unregistered action")
            for v in reads:
                if isinstance(v, View):
                    if self.views.get(v.name) is not v:
                        raise ValueError("unknown projection")
                elif self.functions.get(v.name) is not v or not v.driver:
                    raise ValueError("only registered workflow outputs are readable")
            if any(self.functions.get(c.name) is not c or c.driver for c in calls):
                raise ValueError("only registered helpers are callable")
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
            transitions = {}
            for callback in loops:
                transition = Transition.register(callback)
                if callback.__name__ in transitions:
                    raise ValueError("duplicate transition")
                transitions[callback.__name__] = transition
            fn = Function(
                name,
                body,
                driver,
                tuple(reads),
                tuple(calls),
                allowed,
                transitions,
                TypeAdapter(tuple[types]),  # ty: ignore[invalid-type-form]  # Runtime positional schema.
                TypeAdapter(hints["return"]),
                tuple(maintain),
                tuple(commit),
                final,
                final.element(driver, hints["return"]) if isinstance(final, FinalPage) else None,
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
            (fn.name, page.items, page.key, page.limit) if isinstance(page, FinalPage) else (fn.name, None, None, 1)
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
        views = [
            [v.name, v.key, v.model.model_json_schema(), v.readiness, v.fields] for _, v in sorted(self.views.items())
        ]
        functions = [
            [
                f.name,
                f.driver.name if f.driver else None,
                sorted(f.inputs()),
                sorted(c.name for c in f.calls),
                sorted(a.name for a in f.maintained),
                sorted(a.name for a in f.committed),
                sorted(o.name for o in f.observes),
                [[k, t.state.json_schema(), t.inputs.json_schema()] for k, t in sorted(f.loops.items())],
                f.args.json_schema(),
                f.result.json_schema(),
            ]
            for _, f in sorted(self.functions.items())
        ]
        actions = [
            [
                a.name,
                [bool(a.updater), bool(a.remover), bool(a.compensator)],
                a.inverse_of.name if a.inverse_of else None,
                a.payload.json_schema(),
                a.result.json_schema(),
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
                o.args.json_schema(),
                o.result.json_schema(),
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
        return digest("json-v10", manifest)
