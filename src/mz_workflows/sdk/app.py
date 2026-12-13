"""The deployment manifest also defines the worker's read and call capabilities."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol.framed import digest, same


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


@dataclass(eq=False)
class Function:
    name: str
    body: Callable[..., Coroutine[Any, Any, Any]]
    driver: View | None
    reads: tuple[View | Function, ...]
    calls: tuple[Function, ...]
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

    def view(self, name: str, key: str, model: type[BaseModel], *, readiness: str | None = None) -> View:
        if name.startswith("@") or name in self.views or not name or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        view = View(name, key, model, readiness)
        self.views[name] = view
        return view

    def workflow(self, *, over: View, reads=(), calls=()):
        return self._register(over, reads, calls)

    def compute(self, *, reads=(), calls=()):
        return self._register(None, reads, calls)

    def _register(self, driver, reads, calls):
        def register(body) -> Function:
            name = body.__name__
            if name in self.functions or not name.isidentifier() or not inspect.iscoroutinefunction(body):
                raise ValueError(f"invalid or duplicate async function: {name}")
            if driver is not None and self.views.get(driver.name) is not driver:
                raise ValueError("unknown driver")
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
            fn = Function(
                name,
                body,
                driver,
                tuple(reads),
                tuple(calls),
                TypeAdapter(tuple[types]),  # ty: ignore[invalid-type-form]  # Runtime positional schema.
                TypeAdapter(hints["return"]),
            )
            self.functions[name] = fn
            return fn

        return register

    @property
    def manifest(self) -> str:
        views = [[v.name, v.key, v.model.model_json_schema(), v.readiness] for _, v in sorted(self.views.items())]
        functions = [
            [
                f.name,
                f.driver.name if f.driver else None,
                sorted(f.inputs()),
                sorted(c.name for c in f.calls),
                f.args.json_schema(),
                f.result.json_schema(),
            ]
            for _, f in sorted(self.functions.items())
        ]
        return digest("stage1-json-v1", [self.build, views, functions])
