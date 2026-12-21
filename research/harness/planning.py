"""Typed functions do the thinking. Only the application proposes a business operation."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from mz_workflows import Continue, Stop

type Judgment[Q, A] = Callable[[Q], Awaitable[A]]


@dataclass(frozen=True)
class Exhausted[S]:
    state: S


async def investigate[S, R](
    initial: S, advance: Callable[[S], Awaitable[Continue[S] | Stop[R]]], *, limit: int
) -> R | Exhausted[S]:
    """Bound logical steps. An advance may use a model, a tool or another investigation."""
    if limit < 0:
        raise ValueError("negative step limit")
    state = initial
    for _ in range(limit):
        step = await advance(state)
        if isinstance(step, Stop):
            return step.state
        if not isinstance(step, Continue):
            raise TypeError("expected Continue or Stop")
        state = step.state
    return Exhausted(state)


@dataclass(frozen=True)
class Proposal[T]:
    """Alternatives for one business operation share a key."""

    key: str
    target: T

    def __post_init__(self):
        if not self.key:
            raise ValueError("empty business key")


@dataclass(frozen=True)
class Plan[S, T]:
    """Current public answer for one responsibility, with zero or more proposed operations."""

    status: S
    proposals: tuple[Proposal[T], ...] = ()
