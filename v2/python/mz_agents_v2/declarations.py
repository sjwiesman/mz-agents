"""Python declaration syntax and native annotation inspection for v2."""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Generic, TypeVar, get_type_hints

from pydantic import BaseModel

from .values import decode, milliseconds, schema

T = TypeVar("T")
A = TypeVar("A")
R = TypeVar("R")


def params(fn: Callable) -> list[Any]:
    hints = get_type_hints(fn)
    return [hints.get(name, Any) for name in inspect.signature(fn).parameters]


def result_type(fn: Callable) -> Any:
    return get_type_hints(fn).get("return", Any)


@dataclass(frozen=True)
class View(Generic[T]):
    relation: str
    key: str | None
    row: type[T]

    @property
    def columns(self) -> list[str]:
        return list(self.row.model_fields)

    def decl(self) -> dict:
        return {"relation": self.relation, "key": self.key, "columns": self.columns}


def view(relation: str, *, key: str | None, row: type[T]) -> View[T]:
    if not issubclass(row, BaseModel):
        raise TypeError("view row must be a Pydantic model")
    return View(relation, key, row)


@dataclass(frozen=True, kw_only=True)
class Retry:
    max_attempts: int = 1
    backoff: timedelta = timedelta(0)

    def decl(self) -> dict:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        return {"max_attempts": self.max_attempts, "backoff_ms": milliseconds(self.backoff)}


@dataclass(frozen=True, kw_only=True)
class Idempotent:
    ttl: timedelta

    def decl(self) -> dict:
        return {"kind": "idempotent", "ttl_ms": milliseconds(self.ttl)}


@dataclass(frozen=True)
class NotIdempotent:
    def decl(self) -> dict:
        return {"kind": "not_idempotent"}


_DEFAULT_RETRY = Retry()


class Action(Generic[A, R]):
    def __init__(
        self,
        fn: Callable,
        name: str,
        *,
        key: Sequence[str],
        idempotency: Idempotent | NotIdempotent,
        settle: timedelta = timedelta(0),
        retry: Retry = _DEFAULT_RETRY,
        undo: Action | None = None,
        undo_args: Callable | None = None,
        budget: dict | None = None,
        value: Callable | None = None,
        on_conflict: str = "hold",
    ) -> None:
        functools.update_wrapper(self, fn)
        self.fn, self.name, self.key = fn, name, tuple(key)
        self.idempotency, self.settle, self.retry = idempotency, settle, retry
        self.undo, self.undo_args, self.budget, self.value = undo, undo_args, budget, value
        self.on_conflict = on_conflict
        self.check: Callable | None = None

    @property
    def args_type(self) -> Any:
        return params(self.fn)[0]

    @property
    def output_type(self) -> Any:
        return result_type(self.fn)

    def hold_while(self, fn: Callable) -> Callable:
        self.check = fn
        return fn

    def decode(self, value: Any) -> A:
        return decode(self.args_type, value)

    def decl(self) -> dict:
        return {
            "name": self.name,
            "key": list(self.key),
            "args_schema": schema(self.args_type),
            "idempotency": self.idempotency.decl(),
            "settle_ms": milliseconds(self.settle),
            "retry": self.retry.decl(),
            "undo": None if self.undo is None else self.undo.name,
            "budget": self.budget,
            "on_conflict": self.on_conflict,
        }

    def __call__(self, args: A, idempotency_key: str) -> Any:
        return self.fn(args, idempotency_key)


def action(name: str, **options: Any) -> Callable:
    def decorate(fn: Callable) -> Action:
        return Action(fn, name, **options)

    return decorate


class Tool(Generic[R]):
    def __init__(self, fn: Callable, name: str, version: str, retry: Retry) -> None:
        functools.update_wrapper(self, fn)
        self.fn, self.name, self.version, self.retry = fn, name, version, retry

    def decl(self) -> dict:
        return {
            "name": self.name,
            "version": self.version,
            "args_schema": {"type": "array"},
            "result_schema": schema(result_type(self.fn)),
            "retry": self.retry.decl(),
        }

    def __call__(self, *args: Any) -> Any:
        return self.fn(*args)


def tool(name: str, *, version: str, retry: Retry = _DEFAULT_RETRY) -> Callable:
    return lambda fn: Tool(fn, name, version, retry)


@dataclass(frozen=True)
class Step(Generic[R]):
    workflow: Workflow
    fn: Callable

    @property
    def name(self) -> str:
        return self.fn.__name__


class Workflow:
    def __init__(
        self, name: str, *, cases: View | None = None, children: Sequence[str | Workflow] | None = None
    ) -> None:
        self.name, self.cases, self.children = name, cases, children
        self.body: Callable | None = None
        self.steps: dict[str, Step] = {}
        self.revisit_body: Callable | None = None

    def run(self, fn: Callable) -> Callable:
        if self.body is not None:
            raise ValueError("workflow already has a body")
        self.body = fn
        return fn

    def step(self, fn: Callable) -> Step:
        if fn.__name__ in self.steps:
            raise ValueError("duplicate step name")
        step = Step(self, fn)
        self.steps[step.name] = step
        return step

    @property
    def input_type(self) -> Any:
        types = params(self.body)
        return types[1] if len(types) > 1 and types[1] is not Any else self.cases.row if self.cases else Any

    def revisit(self, fn: Callable) -> Callable:
        if self.revisit_body is not None:
            raise ValueError("workflow already has a revisit handler")
        self.revisit_body = fn
        return fn
