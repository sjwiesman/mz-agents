"""Makes time pass faster in tests.

Every duration the SDK turns into milliseconds (settle windows, sleeps,
timeouts, expire_after, budget windows) goes through `ms`. A Simulation compresses
time by setting a scale below 1. None of these durations enters a fingerprint,
so scaling changes no identity.

The scale is a context variable, so two Simulations in one process (or on
different threads) do not see each other's scale. asyncio tasks and
`asyncio.to_thread` inherit it from where they were started.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

from mz_workflows.sdk.errors import UsageError

_scale: ContextVar[float] = ContextVar("mz_workflows_time_scale", default=1.0)
_MS = timedelta(milliseconds=1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ms(d: timedelta) -> int:
    """Milliseconds, rounded to the nearest. timedelta / timedelta divides the
    exact integer microseconds, so a whole number of milliseconds is exact."""
    return round(d / _MS * _scale.get())


def ms_of(t: datetime) -> int:
    """Unix milliseconds of an aware datetime. An absolute time is not scaled. A naive one is
    refused: it would be read in the host's timezone, so the same request would get different
    deadlines on different hosts."""
    if t.tzinfo is None or t.utcoffset() is None:
        raise UsageError(f"needs a timezone-aware datetime, not {t!r} (for example, tzinfo=UTC)")
    return (t - _EPOCH) // _MS


def scale() -> float:
    """The current scale: 1 outside `scaled`."""
    return _scale.get()


@contextmanager
def scaled(factor: float) -> Generator[None]:
    """Multiplies every duration converted by `ms` by `factor` within the block."""
    token = _scale.set(factor)
    try:
        yield
    finally:
        _scale.reset(token)
