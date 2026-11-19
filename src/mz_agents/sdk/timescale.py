"""Duration scaling, for Simulation.

Every duration the SDK turns into milliseconds (settle windows, sleeps,
timeouts, expire_after, budget windows) goes through `ms`. A Simulation compresses
time by setting a scale below 1. None of these durations enters a fingerprint,
so scaling changes no identity.

The scale is a context variable, so two Simulations in one process (or on
different threads) do not see each other's scale. asyncio tasks and
`asyncio.to_thread` inherit it from where they were started.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta

_scale: ContextVar[float] = ContextVar("mz_agents_time_scale", default=1.0)
_MS = timedelta(milliseconds=1)


def ms(d: timedelta) -> int:
    """Milliseconds, rounded to the nearest. timedelta / timedelta divides the
    exact integer microseconds, so a whole number of milliseconds is exact."""
    return round(d / _MS * _scale.get())


def scale() -> float:
    """The current scale: 1 outside `scaled`."""
    return _scale.get()


@contextmanager
def scaled(factor: float) -> Iterator[None]:
    """Multiplies every duration converted by `ms` by `factor` within the block."""
    token = _scale.set(factor)
    try:
        yield
    finally:
        _scale.reset(token)
