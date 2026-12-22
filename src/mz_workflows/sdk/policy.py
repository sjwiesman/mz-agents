"""Provider contracts shared by registration, evidence verification and dispatch."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from inspect import isasyncgenfunction, iscoroutinefunction
from typing import Any, get_args, get_origin

from pydantic import TypeAdapter

from mz_workflows.sdk.rules import Compiled, Rule, allocation_policy, call_policy, decision_policy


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
class RuleSet:
    """What a request needs before it can go ahead, and its place in line."""

    policy: Callable[..., Iterable[Rule]] | None = None
    defer_ms: int = 0
    reserve_after_ms: int | None = 0
    wait: bool = False

    def __post_init__(self):
        integer(self.defer_ms)
        if self.reserve_after_ms is not None:
            integer(self.reserve_after_ms)
        if self.policy is None:
            if self.wait or self.defer_ms or self.reserve_after_ms != 0:
                raise ValueError("a place in line needs rules")
        elif not callable(self.policy) or iscoroutinefunction(self.policy) or isasyncgenfunction(self.policy):
            raise ValueError("rules must be a synchronous function")

    def call(self, *args: Any, release: bool = False) -> Compiled | None:
        if self.policy is None:
            return None
        return call_policy(
            self.policy(*args), defer_ms=self.defer_ms, reserve_after_ms=self.reserve_after_ms, release=release
        )

    def decision(self, driver: Any, accept: str, release: Iterable[str]) -> Compiled | None:
        assert self.policy
        return decision_policy(
            self.policy(driver),
            accept=accept,
            release=release,
            wait=self.wait,
            defer_ms=self.defer_ms,
            reserve_after_ms=self.reserve_after_ms,
        )

    def allocation(self, target: Any) -> Compiled:
        assert self.policy
        return allocation_policy(
            self.policy(target), wait=self.wait, defer_ms=self.defer_ms, reserve_after_ms=self.reserve_after_ms
        )

    @property
    def signature(self) -> list:
        """Changing these needs a new deployment, like any other registered contract."""
        return [getattr(self.policy, "__qualname__", None), self.defer_ms, self.reserve_after_ms, self.wait]


NO_RULES = RuleSet()


@dataclass(eq=False)
class Observable[R]:
    name: str
    body: Callable[..., Any]
    version: str
    args: TypeAdapter
    result: TypeAdapter[R]
    ttl_ms: int | None
    timeout_ms: int
    rules: RuleSet = NO_RULES
