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


@dataclass(frozen=True)
class Budget:
    """Names share rolling capacity. Partition and units are pure functions of the request."""

    name: str
    limit: int
    window_ms: int
    partition: Callable[..., str] = lambda owner, *args: ""
    units: Callable[..., int] = lambda *args: 1

    def __post_init__(self):
        if not self.name:
            raise ValueError("a budget name is required")
        integer(self.limit, minimum=1)
        integer(self.window_ms, minimum=1)


# A provider quote and a business charge can share a budget name. Each
# lane has its own capacity and occurs at most once in a single request.
type Quotes = dict[str, tuple[str, str, int]]


def quotes(owner: str, *args: Any, budget: Budget | None = None, calls: Budget | None = None) -> Quotes:
    charges = {}
    for lane, limit in (("business", budget), ("provider", calls)):
        if limit is None:
            continue
        bucket = limit.partition(owner, *args)
        if not isinstance(bucket, str):
            raise ValueError("budget partitions must be text")
        charges[lane] = (limit.name, bucket, integer(limit.units(*args)))
    return charges


@dataclass(eq=False)
class Observable[R]:
    name: str
    body: Callable[..., Any]
    version: str
    args: TypeAdapter
    result: TypeAdapter[R]
    ttl_ms: int | None
    timeout_ms: int
    calls: Budget | None
