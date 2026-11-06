"""Duration scaling, for Simulation.

Every duration the SDK turns into milliseconds (settle windows, sleeps,
timeouts, fresh_for, budget windows) goes through `ms`. A Simulation compresses
time by setting a scale below 1. None of these durations enters a fingerprint,
so scaling changes no identity.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from collections.abc import Iterator

_scale = 1.0


_MS = timedelta(milliseconds=1)


def ms(d: timedelta) -> int:
    """Milliseconds, rounded to the nearest. timedelta / timedelta divides the
    exact integer microseconds, so a whole number of milliseconds is exact."""
    return round(d / _MS * _scale)


def scale() -> float:
    return _scale


@contextmanager
def scaled(factor: float) -> Iterator[None]:
    global _scale
    prior, _scale = _scale, factor
    try:
        yield
    finally:
        _scale = prior
