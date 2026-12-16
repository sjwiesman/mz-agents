"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine, Iterable
from dataclasses import dataclass
from datetime import timedelta
from functools import wraps
from typing import Any, Literal, get_args, get_origin, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same
from mz_workflows.sdk.policy import Observable, integer, receipt_type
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
class Resource:
    """One accounting authority per partition, shared across all claim producers."""

    name: str
    over: View | Observable[int] | None
    limit: int | str | None
    price: str | None
    window_ms: int

    @property
    def prefix(self) -> str:
        return "resource/" + digest("resource", [self.name, self.limit, self.price, self.window_ms]) + "/"

    def consume(self, units: int = 1, *, key: str = "all") -> Claim:
        return Claim(self, key, units, "consume")

    def credit(self, units: int, *, key: str) -> Claim:
        return Claim(self, key, units, "credit")

    def reserve(self, units: int, *, key: str = "all") -> Claim:
        """Charge at most this much, settling to the provider's measured usage."""
        return Claim(self, key, units, "reserve")

    def hold(self, units: int = 1, *, key: str = "all") -> Claim:
        """Release these units as soon as the invocation completes."""
        return Claim(self, key, units, "hold")


@dataclass(frozen=True)
class Claim:
    resource: Resource
    key: str
    units: int
    kind: Literal["consume", "credit", "reserve", "hold"]

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError("expected a nonempty resource key")
        integer(self.units, minimum=1)
        if self.kind not in ("consume", "credit", "reserve", "hold"):
            raise ValueError("unknown claim lifetime")

    @property
    def lane(self) -> str:
        return self.resource.prefix + self.key


type Quotes = tuple[Claim, ...]


def quotes(policy: Callable | None, *args: Any) -> Quotes:
    if policy is None:
        return ()
    result = policy(*args)
    claims = (result,) if isinstance(result, Claim) else tuple(result)
    if not claims or not all(isinstance(c, Claim) for c in claims):
        raise ValueError("expected nonempty resource claims")
    if sum(c.kind == "reserve" for c in claims) > 1:
        raise ValueError("one measured reservation per call")
    return claims


def dispatch_quotes(policy, *args) -> Quotes:
    claims = quotes(policy, *args)
    if len({c.lane for c in claims}) != len(claims):
        raise ValueError("duplicate dispatch resource")
    return claims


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

    admission: Callable | None
    timeout_ms: int
    types: tuple[Any, Any] | None = None
    updater: Callable | None = None
    remover: Callable | None = None
    compensator: Callable | None = None
    inverse_of: Action | None = None
    applied_by: Action | None = None

    @property
    def local(self) -> bool:
        return (self.inverse_of or self).body is None

    async def invoke(self, ctx: ActionCtx, target: T | None, previous: T | None, receipt: R | None):
        if self.local or self.body is None:
            raise ValueError("local claims execute in DDIR")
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
        return digest("resource", [self.name, key]), key, () if self.local else self.charges(value)

    def charges(self, value: T) -> Quotes:
        return dispatch_quotes(self.admission, value)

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


class Pending[T](BaseModel):
    """The exact request under review, keyed by admission_id."""

    key: str
    admission_id: str
    request: T


class Result[T](BaseModel):
    """The permanent result and the business key it filled."""

    key: str
    value: T


@dataclass(frozen=True)
class Current:
    """Look up the producer by the driver's key field and require its result to match the value field."""

    producer: Function
    key: str
    value: str

    def validate(self, app: App, driver: View) -> None:
        fields = driver.model.model_fields
        if self.key not in fields or fields[self.key].annotation is not str or self.value not in fields:
            raise ValueError("Current requires a text key and a value on the driver")
        producer = self.producer
        if not isinstance(producer, Function) or not producer.driver:
            raise ValueError("Current requires a live workflow")
        result = get_type_hints(producer.body)["return"]
        value: Any = fields[self.value].annotation
        if value is None or (result != value and result != value | None):
            raise ValueError("Current terms must match the producer's result type")
        # No same-cut feedback through a new terminal result or a local
        # action refusal. Helpers, loops and recorded observations are fine.
        seen = set()
        visit = [producer]
        while visit:
            fn = visit.pop()
            if fn in seen:
                continue
            seen.add(fn)
            if app.functions.get(fn.name) is not fn or fn.final or fn.maintained or fn.committed:
                raise ValueError("Current requires registered read-only live dependencies")
            visit.extend(fn.calls)
            visit.extend(f for f in fn.reads if isinstance(f, Function))
            if any(isinstance(v, DecisionView) for v in (*fn.reads, fn.driver)):
                raise ValueError("Current cannot depend on a decision projection")

    def basis(self, request: BaseModel):
        key = getattr(request, self.key)
        terms = getattr(request, self.value)
        if not key or terms is None:
            raise ValueError("Current requires a nonempty key and non-null terms")
        return (self.producer.name, key), encode(self.producer.result, terms)


@dataclass(frozen=True)
class DecisionView(View):
    decision: str = ""
    pending: bool = False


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
    admission: Callable[..., Claim | Iterable[Claim]] | None = None

    requires: Current | None = None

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
            and (self.requires is None or "superseded" in release)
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


@dataclass(eq=False, kw_only=True)
class Decision(Function):
    pending: DecisionView
    results: DecisionView


class App:
    def __init__(self, build: str):
        if not build:
            raise ValueError("a build is required")
        self.build = build
        self.views: dict[str, View] = {}
        self.resources: dict[str, Resource] = {}
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}

    def view(self, name: str, key: str, model: type[BaseModel], *, readiness: str | None = None) -> View:
        if name.startswith("@") or name in self.views or not name or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        view = View(name, key, model, readiness)
        self.views[name] = view
        return view

    def _known_view(self, view: View) -> bool:
        if isinstance(view, DecisionView):
            owner = self.functions.get(view.decision)
            if not isinstance(owner, Decision) or view is not (owner.pending if view.pending else owner.results):
                raise ValueError("foreign decision view")
            if self.views.get(view.name, view) is not view:
                raise ValueError("decision view name already in use")
            return True
        return isinstance(view, View) and self.views.get(view.name) is view

    def resource(
        self,
        name: str | None = None,
        *,
        over: View | Observable[int] | None = None,
        limit: int | str | None = None,
        price: str | None = None,
        window: timedelta | None = None,
    ) -> Resource:
        if over is None:
            if not isinstance(name, str) or not name or price is not None or type(limit) is not int:
                raise ValueError("an internal resource requires a name and integer limit")
            integer(limit, minimum=1)
            span = 0
            if window is not None:
                if not isinstance(window, timedelta) or window.microseconds % 1000:
                    raise ValueError("expected a whole number of milliseconds")
                span = integer(window // timedelta(milliseconds=1), minimum=1)
            resource = Resource(name, None, limit, None, span)
            if any(c.name == name and c != resource for c in self.resources.values()):
                raise ValueError("inconsistent resource definition")
            return self.resources.setdefault(resource.prefix, resource)
        if window is not None or name is not None or isinstance(limit, int):
            raise ValueError("external resources use their source name and lifetime")
        if any(c.over is None and c.name == over.name for c in self.resources.values()):
            raise ValueError("inconsistent resource definition")
        if isinstance(over, View):
            if self.views.get(over.name) is not over:
                raise ValueError("unknown capacity view")
            field = over.model.model_fields.get(limit) if limit else None
            if field is None or field.annotation is not int:
                raise ValueError("capacity requires an integer limit field")
        else:
            if self.observables.get(over.name) is not over or limit is not None:
                raise ValueError("expected a registered quantity observable without a limit field")
            if over.ttl_ms is None or over.admission is not None:
                raise ValueError("quantity reads require a TTL and cannot require claims")
            hints = get_type_hints(over.body)
            args = tuple(hints[k] for k in inspect.signature(over.body).parameters)
            if args != (str,) or hints["return"] is not int:
                raise ValueError("quantity reads require (key: str) -> int")
        if price is not None:
            field = over.model.model_fields.get(price) if isinstance(over, View) else None
            if not field or field.annotation is not int:
                raise ValueError("capacity requires an integer price field on a view")
        if any(c.over is over and c.limit == limit and c.price != price for c in self.resources.values()):
            raise ValueError("a capacity field must have one valuation policy")
        capacity = Resource(over.name, over, limit, price, 0)
        return self.resources.setdefault(capacity.prefix, capacity)

    def claim(self, *, key: Callable[[Any], str] | None = None, applied_by: Action | None = None):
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
            action = Action(name, key, None, target, target, body, 0, applied_by=applied_by)
            self.actions[name] = action
            return action

        return register

    def demands(self, action: Action, raw: str) -> dict[str, int] | None:
        """Only a registered policy can charge capacity. DDIR derives releases from prior receipts."""
        if not action.local:
            return None
        if action.inverse_of:
            return {}
        assert action.admission
        value = action.payload.validate_json(raw, strict=True)
        units: dict[str, int] = {}
        for need in quotes(action.admission, value):
            if self.resources.get(need.resource.prefix) is not need.resource:
                raise ValueError("expected consumption of a registered capacity")
            if need.kind != "consume" or need.resource.window_ms:
                raise ValueError("local claims require non-expiring consumption")
            if isinstance(need.resource.over, Observable) != (action.applied_by is not None):
                raise ValueError("sampled capacities require applied_by and cannot mix with view limits")
            k = need.lane
            units[k] = integer(units.get(k, 0) + need.units, minimum=1)
        return units

    def observable(
        self,
        *,
        version: str = "1",
        ttl_ms: int | None = None,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        admission: Callable | None = None,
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
                admission,
            )
            self.observables[name] = obs
            return obs

        return register

    def action(
        self,
        *,
        key: Callable[[Any], str],
        admission: Callable | None = None,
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
                admission,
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
    ):
        maintain, commit = tuple(maintain), tuple(commit)
        if any(a.inverse_of for a in (*maintain, *commit)):
            raise ValueError("compensation requires a saga")
        return self._register(over, reads, calls, observes, loops, maintain, commit)

    def decision(
        self,
        *,
        over: View,
        reads=(),
        requires: Current | None = None,
        admission: Callable[..., Claim | Iterable[Claim]] | None = None,
        page: FinalPage | None = None,
    ):
        """Bind one immutable outcome per key. Only direct reads are permitted."""
        from mz_workflows.sdk.worker import DecisionCtx

        if not self._known_view(over):
            raise ValueError("expected a registered decision driver")
        if page is not None and not isinstance(page, FinalPage):
            raise ValueError("expected a FinalPage")
        if requires is not None:
            if not isinstance(requires, Current) or page is not None:
                raise ValueError("Current requires a single decision")
            requires.validate(self, over)
        final = page or True
        if admission is not None:
            if (
                final is not True
                or not inspect.isfunction(admission)
                or inspect.iscoroutinefunction(admission)
                or inspect.isasyncgenfunction(admission)
            ):
                raise ValueError("admission requires a synchronous policy on a single decision")
            params = list(inspect.signature(admission).parameters.values())
            if (
                len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or get_type_hints(admission).get(params[0].name) is not over.model
            ):
                raise ValueError("admission policy must take the declared driver")
        register = self._register(over, reads, (), (), (), final=final, admission=admission, requires=requires)

        def decorate(fn):
            if (
                not inspect.isfunction(fn)
                or inspect.iscoroutinefunction(fn)
                or inspect.isgeneratorfunction(fn)
                or inspect.isasyncgenfunction(fn)
            ):
                raise ValueError("a decision must be a synchronous function")

            @wraps(fn)
            async def invoke(ctx, row):
                return fn(DecisionCtx(ctx), row)

            return register(invoke)

        return decorate

    def saga(self, *, over: View, actions):
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def compute(self, *, reads=(), calls=(), observes=(), loops=()):
        return self._register(None, reads, calls, observes, loops)

    def _register(
        self, driver, reads, calls, observes, loops, maintain=(), commit=(), final=False, admission=None, requires=None
    ):
        reads, calls, observes, loops = tuple(reads), tuple(calls), tuple(observes), tuple(loops)
        if final and (
            calls
            or observes
            or loops
            or maintain
            or commit
            or any(not isinstance(v, View) and not (isinstance(v, Function) and v.final) for v in reads)
        ):
            raise ValueError("decisions only support direct views and final outputs")

        def register(body) -> Function:
            name = body.__name__
            if name in self.functions or not name.isidentifier() or not inspect.iscoroutinefunction(body):
                raise ValueError(f"invalid or duplicate async function: {name}")
            if driver is not None and not self._known_view(driver):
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
                    if not self._known_view(v):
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
            args = (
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
                admission,
                requires,
            )
            if final:
                assert driver is not None
                result = get_args(hints["return"])[0] if isinstance(final, FinalPage) else hints["return"]

                def projection(model, pending):
                    suffix = "pending" if pending else "results"
                    column = "admission_id" if pending else "row_key"
                    return DecisionView(f"mw.{name}_{suffix}", column, model, decision=name, pending=pending)

                fn = Decision(
                    *args,
                    pending=projection(Pending.__class_getitem__(driver.model), True),
                    results=projection(Result.__class_getitem__(result), False),
                )
            else:
                fn = Function(*args)
            if any(a.local for a in (*maintain, *commit)):
                self.guard_sources(fn)
            # Subscribe only to projections used by a registered consumer.
            for item in (driver, *reads):
                if isinstance(item, DecisionView):
                    self.views[item.name] = item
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
                bool(a.admission),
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
                bool(o.admission),
            ]
            for _, o in sorted(self.observables.items())
        ]
        manifest = [self.build, views, functions, actions, observables]
        local = sorted(a.name for a in self.actions.values() if a.local)
        if self.resources or local:
            manifest.extend([sorted(self.resources), local])
        if pairs := self.applications():
            manifest.append(pairs)
        if contracts := self.finalizers():
            manifest.append(sorted(contracts))
            manifest.append(
                sorted(
                    (fn.name, fn.admission.__name__)
                    for fn in self.functions.values()
                    if inspect.isfunction(fn.admission)
                )
            )
        requirements = sorted(
            (fn.name, r.producer.name, r.key, r.value)
            for fn in self.functions.values()
            if (r := fn.requires) is not None
        )
        return digest("decisions-v1", [manifest, requirements])
