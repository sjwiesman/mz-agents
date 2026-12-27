"""Provider contracts shared by registration, evidence verification and dispatch."""

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import timedelta
from inspect import isasyncgenfunction, iscoroutinefunction
from typing import Annotated, Any, get_args, get_origin

from pydantic import TypeAdapter

from mz_workflows.sdk.rules import Rule
from mz_workflows_contracts.application import MAX_NUMBER


class ObservationFailed(Exception):
    """An observable has no answer to give, for example because the thing does not exist.

    Raise it in the handler of an observable. The await of ctx.call raises it in the workflow, which
    can catch it. The answer is kept like any other, so asking again gives the same failure until its
    ttl ends. After any other exception the engine asks again, three times in all. mw.failures then
    lists the question.
    """


class Retryable(Exception):
    """The service turned this attempt away and did nothing, but may accept a later one.

    Raise it in the handler of an action or an observable, and only if it is certain that nothing
    happened. After a timeout or a lost connection the service may have done the work, so let those
    exceptions propagate. A workflow cannot catch it. The engine asks again after a pause, three times in
    all, and mw.failures then lists the request. A lookup that raises it is always asked again.

    The message goes into the operation history, so do not put secrets in it.
    """


@dataclass(frozen=True)
class Measured[T]:
    """Report what a call used, so that it replaces the estimate that its rules took.

        async def complete(team: str, prompt: str) -> Measured[str]:
            reply = await service.complete(prompt)
            return Measured(reply.text, reply.tokens)

    Callers get only the value. The usage must not exceed the estimate.
    """

    value: T
    units: int


def receipt_type(annotation: Any) -> Any:
    """A handler returns its receipt directly or inside a Measured. Constraints on either apply to it."""
    if get_origin(annotation) is Annotated:
        inner, *metadata = get_args(annotation)
        inner = receipt_type(inner)
        return Annotated[inner, *metadata]
    return get_args(annotation)[0] if get_origin(annotation) is Measured else annotation


def integer(value: int, *, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= MAX_NUMBER:
        raise ValueError(f"expected a whole number from {minimum} to 10**15")
    return value


def milliseconds(duration: timedelta | None, *, minimum: int = 0) -> int:
    """The engine counts whole milliseconds. No duration means zero."""
    if duration is None:
        return integer(0, minimum=minimum)
    if not isinstance(duration, timedelta) or duration % timedelta(milliseconds=1):
        raise ValueError("expected a timedelta of whole milliseconds")
    return integer(duration // timedelta(milliseconds=1), minimum=minimum)


@dataclass(frozen=True)
class Place:
    """Where a waiting request stands in line. Requests line up in the order they arrive.

        Place(defer=timedelta(minutes=5))            lets urgent work go first
        Place(reserve_after=timedelta(seconds=30))   lets smaller requests pass for that long

    Args:
        defer: Stand in line as if the request had arrived this much later.
        reserve_after: After waiting this long, keep the room it needs from later requests. The
            default does so at once. None never does, so it could wait forever.
    """

    defer: timedelta = timedelta(0)
    reserve_after: timedelta | None = timedelta(0)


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

    @classmethod
    def of(cls, policy: Callable[..., Iterable[Rule]] | None, place: Place | None, wait: bool = False) -> "RuleSet":
        if place is None:
            return cls(policy, wait=wait)
        if policy is None:
            raise ValueError("a place in line needs rules")
        reserve = None if place.reserve_after is None else milliseconds(place.reserve_after)
        return cls(policy, milliseconds(place.defer), reserve, wait)


NO_RULES = RuleSet()


@dataclass(eq=False)
class Observable[**P, R]:
    """What app.observable returns. Ask it with ctx.call."""

    name: str
    body: Callable[P, Awaitable[R | Measured[R]]]
    version: str
    args: TypeAdapter
    result: TypeAdapter[R]
    ttl_ms: int | None
    timeout_ms: int
    rules: RuleSet = NO_RULES
    # A worker calls this before it connects, so a missing credential fails at once.
    start: Callable[[], object] | None = None
