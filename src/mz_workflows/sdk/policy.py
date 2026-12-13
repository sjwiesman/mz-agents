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
class Retry:
    max_attempts: int = 1
    backoff_ms: int = 1000
    timeout_ms: int = 10000
    dedup_ms: int = 0

    def __post_init__(self):
        for n in (self.max_attempts, self.backoff_ms, self.timeout_ms):
            integer(n, minimum=1)
        integer(self.dedup_ms)
        if self.dedup_ms and self.dedup_ms <= self.timeout_ms:
            raise ValueError("the deduplication window must fit a full attempt")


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


type Quote = tuple[str | None, str, int]


def quote(budget: Budget | None, owner: str, *args: Any) -> Quote:
    if not budget:
        return None, "", 1
    bucket = budget.partition(owner, *args)
    if not isinstance(bucket, str):
        raise ValueError("budget partitions must be text")
    return budget.name, bucket, integer(budget.units(*args))


@dataclass(eq=False)
class Observable[R]:
    name: str
    body: Callable[..., Any]
    version: str
    args: TypeAdapter
    result: TypeAdapter[R]
    ttl_ms: int | None
    cooldown_ms: int
    retry: Retry
    calls: Budget | None
