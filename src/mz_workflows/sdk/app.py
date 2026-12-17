"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine, Iterable
from dataclasses import dataclass
from typing import Any, get_args, get_origin, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same
from mz_workflows.sdk.policy import Budget, Observable, Quotes, integer, quotes, receipt_type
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


@dataclass(frozen=True)
class Capacity:
    """Each unit costs the current partition price, or one if no price field is declared."""

    over: View | Observable[int]
    limit: str | None
    price: str | None = None

    @property
    def prefix(self) -> str:
        return "capacity/" + digest("capacity", [self.over.name, self.limit, self.price]) + "/"

    def consume(self, key: str, units: int) -> Demand:
        return Demand(self, key, units)

    def credit(self, key: str, units: int) -> Demand:
        return Demand(self, key, units, credit=True)


@dataclass(frozen=True)
class Demand:
    capacity: Capacity
    key: str
    units: int
    credit: bool = False

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError("expected a nonempty capacity key")
        integer(self.units, minimum=1)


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

    budget: Budget | None
    calls: Budget | None
    timeout_ms: int
    types: tuple[Any, Any] | None = None
    updater: Callable | None = None
    remover: Callable | None = None
    compensator: Callable | None = None
    inverse_of: Action | None = None
    allocation: Callable[[T], Iterable[Demand]] | None = None
    applied_by: Action | None = None

    @property
    def local(self) -> bool:
        return self.allocation is not None or (self.inverse_of is not None and self.inverse_of.allocation is not None)

    async def invoke(self, ctx: ActionCtx, target: T | None, previous: T | None, receipt: R | None):
        if self.local or self.body is None:
            raise ValueError("allocations execute in Materialize")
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

    def bind(self, owner: str, raw: str) -> tuple[str, str, Quotes]:
        value, key = self.identify(raw)
        return digest("resource", [self.name, key]), key, self.charges(owner, value)

    def charges(self, owner: str, value: T) -> Quotes:
        return quotes(owner, value, budget=self.budget, calls=self.calls)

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
    allocation: Callable[..., Iterable[Demand]] | None = None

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

    def allows_pending(self, source: str, accept: str, release: Iterable[str]) -> bool:
        """Only a single final result can wait on a declared view with a text outcome."""
        view = self.inputs().get(source)
        return (
            self.final is True
            and isinstance(view, View)
            and (field := view.model.model_fields.get("outcome")) is not None
            and field.annotation is str
            and isinstance(accept, str)
            and bool(accept.strip())
            and all(isinstance(k, str) and k.strip() and k != accept for k in release)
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
        self.capacities: dict[str, Capacity] = {}
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}

    def view(self, name: str, key: str, model: type[BaseModel], *, readiness: str | None = None) -> View:
        if name.startswith("@") or name in self.views or not name or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        view = View(name, key, model, readiness)
        self.views[name] = view
        return view

    def capacity(self, *, over: View | Observable[int], limit: str | None = None, price: str | None = None) -> Capacity:
        if isinstance(over, View):
            if self.views.get(over.name) is not over:
                raise ValueError("unknown capacity view")
            field = over.model.model_fields.get(limit) if limit else None
            if field is None or field.annotation is not int:
                raise ValueError("capacity requires an integer limit field")
        else:
            if self.observables.get(over.name) is not over or limit is not None:
                raise ValueError("expected a registered quantity observable without a limit field")
            if over.ttl_ms is None or over.calls is not None:
                raise ValueError("quantity reads require a TTL and cannot use a call budget")
            hints = get_type_hints(over.body)
            args = tuple(hints[k] for k in inspect.signature(over.body).parameters)
            if args != (str,) or hints["return"] is not int:
                raise ValueError("quantity reads require (key: str) -> int")
        if price is not None:
            field = over.model.model_fields.get(price) if isinstance(over, View) else None
            if not field or field.annotation is not int:
                raise ValueError("capacity requires an integer price field on a view")
        if any(c.over is over and c.limit == limit and c.price != price for c in self.capacities.values()):
            raise ValueError("a capacity field must have one valuation policy")
        capacity = Capacity(over, limit, price)
        return self.capacities.setdefault(capacity.prefix, capacity)

    def allocation(self, *, key: Callable[[Any], str] | None = None, applied_by: Action | None = None):
        """An applied allocation inherits the identity of its one definitive provider action."""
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
                or inspect.iscoroutinefunction(body)
                or inspect.isasyncgenfunction(body)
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
            action = Action(name, key, None, target, target, None, None, 0, allocation=body, applied_by=applied_by)
            self.actions[name] = action
            return action

        return register

    def demands(self, action: Action, raw: str) -> dict[tuple[str, str], int] | None:
        """Return the totals of a registered action policy for inspection."""
        terms = self.requirements(action, raw)
        if terms is None:
            return None
        totals = {}
        for need in terms:
            k = need.capacity.prefix, need.key
            totals[k] = totals.get(k, 0) + need.units
        return totals

    def requirements(self, policy: Action | Function, raw: str) -> tuple[Demand, ...] | None:
        """Validate registered callback terms and bigint bounds before DDIR sums them."""
        if not policy.allocation:
            return () if isinstance(policy, Action) and policy.local else None
        sampled = isinstance(policy, Action) and policy.applied_by is not None
        if isinstance(policy, Action):
            terms = tuple(policy.allocation(policy.payload.validate_json(raw, strict=True)))
        else:
            terms = tuple(policy.allocation(*policy.arguments(raw)))
        if not terms:
            raise ValueError("empty allocation")
        units: dict[tuple[str, str, bool], int] = {}
        for need in terms:
            if not isinstance(need, Demand) or self.capacities.get(need.capacity.prefix) is not need.capacity:
                raise ValueError("expected a registered capacity demand")
            if need.credit and isinstance(policy, Action):
                raise ValueError("credits require final allocation")
            if isinstance(need.capacity.over, Observable) != sampled:
                raise ValueError("sampled capacities require applied_by and cannot mix with view limits")
            k = need.capacity.prefix, need.key, need.credit
            units[k] = integer(units.get(k, 0) + need.units, minimum=1)
        return terms

    def observable(
        self,
        *,
        version: str = "1",
        ttl_ms: int | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        calls: Budget | None = None,
    ):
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
                calls,
            )
            self.observables[name] = obs
            return obs

        return register

    def action(
        self,
        *,
        key: Callable[[Any], str],
        budget: Budget | None = None,
        calls: Budget | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
    ):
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
                budget,
                calls,
                timeout_ms,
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
        allocation: Callable[..., Iterable[Demand]] | None = None,
    ):
        maintain, commit = tuple(maintain), tuple(commit)
        if any(a.inverse_of for a in (*maintain, *commit)):
            raise ValueError("compensation requires a saga")
        if not isinstance(final, (bool, FinalPage)):
            raise ValueError("expected a boolean or FinalPage")
        if allocation is not None:
            if (
                final is not True
                or not inspect.isfunction(allocation)
                or inspect.iscoroutinefunction(allocation)
                or inspect.isasyncgenfunction(allocation)
            ):
                raise ValueError("allocation requires a synchronous policy on a single final workflow")
            params = list(inspect.signature(allocation).parameters.values())
            if (
                len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or get_type_hints(allocation).get(params[0].name) is not over.model
            ):
                raise ValueError("allocation policy must take the declared driver")
        return self._register(over, reads, calls, observes, loops, maintain, commit, final, allocation)

    def saga(self, *, over: View, actions):
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def compute(self, *, reads=(), calls=(), observes=(), loops=()):
        return self._register(None, reads, calls, observes, loops)

    def _register(self, driver, reads, calls, observes, loops, maintain=(), commit=(), final=False, allocation=None):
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
            if any(a.remover is None and a.allocation is None for a in maintain):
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
                allocation,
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

    def limits(self):
        limits = {}
        for b in [a.budget for a in self.actions.values()] + [
            f.calls for f in (*self.actions.values(), *self.observables.values())
        ]:
            if b and limits.setdefault(b.name, (b.limit, b.window_ms)) != (b.limit, b.window_ms):
                raise ValueError("inconsistent limits for shared budget")
        return [(name, *values) for name, values in sorted(limits.items())]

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
        views = [[v.name, v.key, v.model.model_json_schema(), v.readiness] for _, v in sorted(self.views.items())]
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
                a.budget and a.budget.name,
                a.calls and a.calls.name,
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
                o.calls and o.calls.name,
            ]
            for _, o in sorted(self.observables.items())
        ]
        manifest = [self.build, views, functions, actions, observables, self.limits()]
        local = sorted(a.name for a in self.actions.values() if a.local)
        if self.capacities or local:
            manifest.extend([sorted(self.capacities), local])
        if pairs := self.applications():
            manifest.append(pairs)
        if contracts := self.finalizers():
            manifest.append(sorted(contracts))
            manifest.append(
                sorted(
                    (fn.name, fn.allocation.__name__)
                    for fn in self.functions.values()
                    if inspect.isfunction(fn.allocation)
                )
            )
        return digest("json-v7", manifest)
