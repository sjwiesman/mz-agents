"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any, Literal, get_args, get_origin, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same
from mz_workflows.sdk.policy import Budget, Observable, Retry, integer, receipt_type
from mz_workflows.sdk.spans import Transition

DEFAULT_RETRY = Retry()
DEFAULT_COOLDOWN_MS = 60000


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
class Operation[T, R]:
    """Use id to deduplicate retries and return the original receipt."""

    id: str
    owner: str
    key: str
    target: T | None
    previous: T | None
    receipt: R | None


@dataclass(eq=False)
class Action[T, R]:
    name: str
    kind: str
    key: Callable[[T], str]
    body: Callable[[Operation[T, R]], Coroutine[Any, Any, R]]
    payload: TypeAdapter[T]
    result: TypeAdapter[R]

    budget: Budget | None
    calls: Budget | None
    retry: Retry

    def bind(self, owner: str, raw: str) -> tuple[str, str]:
        value = self.payload.validate_json(raw, strict=True)
        if value is None or encode(self.payload, value) != raw:
            raise ValueError("invalid target")
        key = self.key(value)
        if not isinstance(key, str) or not key:
            raise ValueError("action keys must be nonempty text")
        scope = owner if self.kind == "maintain" else None
        return digest(self.kind, [self.name, scope, key]), key


@dataclass(eq=False)
class Function:
    name: str
    body: Callable[..., Coroutine[Any, Any, Any]]
    driver: View | None
    reads: tuple[View | Function, ...]
    calls: tuple[Function, ...]
    actions: tuple[Action, ...]
    observes: tuple[Observable, ...]
    loops: dict[str, Transition]
    args: TypeAdapter[Any]
    result: TypeAdapter[Any]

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
        cooldown_ms: int = DEFAULT_COOLDOWN_MS,
        retry: Retry = DEFAULT_RETRY,
        calls: Budget | None = None,
    ):
        if ttl_ms is not None:
            integer(ttl_ms, minimum=1)
        integer(cooldown_ms, minimum=1)
        if not version or retry.dedup_ms:
            raise ValueError("observations require a version and do not write")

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
                cooldown_ms,
                retry,
                calls,
            )
            self.observables[name] = obs
            return obs

        return register

    def action(
        self,
        kind: Literal["maintain", "commit"],
        *,
        key: Callable[[Any], str],
        budget: Budget | None = None,
        calls: Budget | None = None,
        retry: Retry = DEFAULT_RETRY,
    ):
        def register(body) -> Action:
            name = body.__name__
            params = list(inspect.signature(body).parameters.values())
            if (
                kind not in ("maintain", "commit")
                or not callable(key)
                or name in self.actions
                or not inspect.iscoroutinefunction(body)
                or len(params) != 1
                or params[0].kind != params[0].POSITIONAL_OR_KEYWORD
            ):
                raise ValueError("expected a unique async action with one Operation argument")
            hints = get_type_hints(body)
            annotation = hints.get(params[0].name)
            if get_origin(annotation) is not Operation:
                raise ValueError("expected Operation[Target, Receipt]")
            payload, receipt = get_args(annotation)
            if receipt_type(hints.get("return", object())) != receipt:
                raise ValueError("action must return the declared receipt type")
            action = Action(name, kind, key, body, TypeAdapter(payload), TypeAdapter(receipt), budget, calls, retry)
            self.actions[name] = action
            return action

        return register

    def workflow(self, *, over: View, reads=(), calls=(), actions=(), observes=(), loops=()):
        return self._register(over, reads, calls, actions, observes, loops)

    def compute(self, *, reads=(), calls=(), observes=(), loops=()):
        return self._register(None, reads, calls, (), observes, loops)

    def _register(self, driver, reads, calls, actions, observes, loops):
        def register(body) -> Function:
            name = body.__name__
            if name in self.functions or not name.isidentifier() or not inspect.iscoroutinefunction(body):
                raise ValueError(f"invalid or duplicate async function: {name}")
            if driver is not None and self.views.get(driver.name) is not driver:
                raise ValueError("unknown driver")
            if any(self.observables.get(o.name) is not o for o in observes):
                raise ValueError("unregistered observation")
            for action in actions:
                if self.actions.get(action.name) is not action:
                    raise ValueError("unregistered action")
                if action.kind == "maintain" and any(action in f.actions for f in self.functions.values()):
                    raise ValueError("maintain requires one owning workflow")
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
            if not params or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params):
                raise ValueError("expected ctx and required positional arguments")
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
                tuple(actions),
                tuple(observes),
                transitions,
                TypeAdapter(tuple[types]),  # ty: ignore[invalid-type-form]  # Runtime positional schema.
                TypeAdapter(hints["return"]),
            )
            self.functions[name] = fn
            return fn

        return register

    def policies(self):
        for a in self.actions.values():
            yield (a.kind, a.name, None, None, *vars(a.retry).values())
        for o in self.observables.values():
            yield ("observe", o.name, o.ttl_ms, o.cooldown_ms, *vars(o.retry).values())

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
                sorted(a.name for a in f.actions),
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
                a.kind,
                a.payload.json_schema(),
                a.result.json_schema(),
                a.budget and a.budget.name,
                a.calls and a.calls.name,
            ]
            for _, a in sorted(self.actions.items())
        ]
        observables = [
            [o.name, o.version, o.args.json_schema(), o.result.json_schema(), o.calls and o.calls.name]
            for _, o in sorted(self.observables.items())
        ]
        return digest(
            "json-v5", [self.build, views, functions, actions, observables, sorted(self.policies()), self.limits()]
        )
