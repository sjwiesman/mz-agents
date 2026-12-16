"""Provider contracts shared by registration, evidence verification and dispatch."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, get_args, get_origin

from pydantic import TypeAdapter


class ObservationFailed(Exception):
    """A terminal external read failure, distinct from a missing value."""


class Retryable(Exception):
    """The provider definitively refused this attempt without performing a write."""


@dataclass(frozen=True)
class Measured[T]:
    value: T
    units: int


def receipt_type(annotation: Any) -> Any:
    return get_args(annotation)[0] if get_origin(annotation) is Measured else annotation


def integer(value: int, *, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value < 2**63:
        raise ValueError("expected a nonnegative bigint in range")
    return value


@dataclass(eq=False)
class Observable[R]:
    name: str
    body: Callable[..., Any]
    version: str
    args: TypeAdapter
    result: TypeAdapter[R]
    ttl_ms: int | None
    timeout_ms: int
    admission: Callable | None
