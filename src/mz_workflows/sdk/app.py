"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any, get_type_hints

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


class EffectFailed(Exception):
    """A definitive provider refusal. The requested write did not occur."""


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
    body: Callable[..., Coroutine[Any, Any, R]]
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

    async def invoke(self, ctx: ActionCtx, target: T | None, previous: T | None, receipt: R | None):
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
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}

    def view(self, name: str, key: str, model: type[BaseModel], *, readiness: str | None = None) -> View:
        if name.startswith("@") or name in self.views or not name or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        view = View(name, key, model, readiness)
        self.views[name] = view
        return view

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

    def workflow(self, *, over: View, reads=(), calls=(), maintain=(), commit=(), observes=(), loops=()):
        commit = tuple(commit)
        if any(a.inverse_of for a in commit):
            raise ValueError("compensation requires a saga")
        return self._register(over, reads, calls, observes, loops, maintain, commit)

    def saga(self, *, over: View, actions):
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def compute(self, *, reads=(), calls=(), observes=(), loops=()):
        return self._register(None, reads, calls, observes, loops)

    def _register(self, driver, reads, calls, observes, loops, maintain=(), commit=()):
        loops = tuple(loops)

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
            if any(a.remover is None for a in maintain):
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
            )
            self.functions[name] = fn
            return fn

        return register

    def limits(self):
        limits = {}
        for b in [a.budget for a in self.actions.values()] + [
            f.calls for f in (*self.actions.values(), *self.observables.values())
        ]:
            if b and limits.setdefault(b.name, (b.limit, b.window_ms)) != (b.limit, b.window_ms):
                raise ValueError("inconsistent limits for shared budget")
        return [(name, *values) for name, values in sorted(limits.items())]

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
        return digest("json-v7", [self.build, views, functions, actions, observables, self.limits()])
