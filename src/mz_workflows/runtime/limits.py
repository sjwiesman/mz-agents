"""The limits the runtime adapts while it runs: invocations in flight per connection, and observations and
actions in flight per target.

Both are driven by the dispatcher: it records what each answer reports and calls `tick` on a timer. Every
method takes the time as an argument, so a test drives them with no clock.
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Callable, Hashable
from dataclasses import dataclass

WINDOW_ANSWERS = 200  # The most answers an invoke window holds.
WINDOW_SECONDS = 2.0  # The oldest answer an invoke window holds, and the period of a target's recovery.
TICK_SECONDS = 0.1  # How often the dispatcher moves the limits.


class InvokeLimit:
    """How many invocations the runtime keeps in flight on one connection.

    Over a window of the last `WINDOW_ANSWERS` answers no older than `WINDOW_SECONDS`, the target is
    `ceil(sum(wait_us) / sum(cpu_us)) + headroom`, at most `ceiling` and at least 1. Each `tick` moves
    `value` one step toward the target. A movement starts only when the two differ by 2 or more, and goes
    on until `value` reaches the target or the target turns the other way. `value` does not rise while the
    window's mean `queued_us` is more than twice its mean `cpu_us`.

    `value` starts at `headroom`, within 1 and `ceiling`. An empty window has no target and leaves `value`
    where it is. A window with no CPU time and some wait has the target `ceiling`. A `ceiling` of 0 keeps
    `value` at 0."""

    def __init__(self, ceiling: int, headroom: int = 2) -> None:
        self.ceiling = max(0, ceiling)
        self.headroom = headroom
        self.value = self._clamp(headroom)
        self._answers: deque[tuple[float, int, int, int]] = deque()
        self._queued = self._cpu = self._wait = 0
        self._moving = 0  # The direction of the movement under way: 1, -1, or 0 for none.

    def _clamp(self, n: int) -> int:
        return min(self.ceiling, max(1, n))

    def record(self, now: float, queued_us: int, cpu_us: int, wait_us: int) -> None:
        """Adds one answer's timing to the window."""
        self._answers.append((now, queued_us, cpu_us, wait_us))
        self._queued += queued_us
        self._cpu += cpu_us
        self._wait += wait_us
        self._trim(now)

    def _trim(self, now: float) -> None:
        answers = self._answers
        while answers and (len(answers) > WINDOW_ANSWERS or answers[0][0] < now - WINDOW_SECONDS):
            _, queued, cpu, wait = answers.popleft()
            self._queued -= queued
            self._cpu -= cpu
            self._wait -= wait

    def target(self, now: float) -> int | None:
        """The target for the window at `now`, or None when the window is empty."""
        self._trim(now)
        if not self._answers:
            return None
        ratio = math.ceil(self._wait / self._cpu) if self._cpu else (self.ceiling if self._wait else 0)
        return self._clamp(ratio + self.headroom)

    def tick(self, now: float) -> bool:
        """Moves `value` at most one step toward the target. Returns whether it moved."""
        target = self.target(now)
        if target is None or target == self.value:
            self._moving = 0
            return False
        direction = 1 if target > self.value else -1
        if direction != self._moving:
            if abs(target - self.value) < 2:
                self._moving = 0
                return False
            self._moving = direction
        if direction > 0 and self._queued > 2 * self._cpu:
            return False
        self.value += direction
        if self.value == target:
            self._moving = 0
        return True


@dataclass
class _Limit:
    value: int
    cut_at: float  # When it was last halved.
    changed_at: float  # When it last changed.


class TargetLimits[K: Hashable]:
    """Limits on the items in flight per target across all connections, for observations (keyed by
    observable) and actions (keyed by action).

    A target has no limit of its own until a worker answers one of its items `throttled`. Then its limit
    becomes half of what it had in flight, or of its limit when that is lower, and at least 1. It is halved
    at most once per `window` seconds, since the items in flight when it was halved were sent under the
    old limit. Each `window` with no halving it grows by one, and at `ceiling(key)` it is lifted."""

    def __init__(self, ceiling: Callable[[K], int], window: float = WINDOW_SECONDS) -> None:
        self.ceiling = ceiling
        self.window = window
        self.held: dict[K, int] = {}
        self._limits: dict[K, _Limit] = {}

    def limit(self, key: K) -> int | None:
        """The limit on `key`, or None when it has none."""
        got = self._limits.get(key)
        return None if got is None else got.value

    def limited(self) -> list[K]:
        return list(self._limits)

    def room(self, key: K) -> int | None:
        """How many more items of `key` may be in flight, or None when it has no limit."""
        got = self._limits.get(key)
        return None if got is None else got.value - self.held.get(key, 0)

    def take(self, key: K) -> None:
        self.held[key] = self.held.get(key, 0) + 1

    def give(self, key: K) -> None:
        n = self.held.get(key, 0) - 1
        if n > 0:
            self.held[key] = n
        else:
            self.held.pop(key, None)

    def throttled(self, key: K, now: float) -> bool:
        """Records that an item of `key`, still counted in flight, was answered `throttled`. Returns
        whether its limit was cut."""
        got = self._limits.get(key)
        if got is not None and now - got.cut_at < self.window:
            return False
        current = self.ceiling(key) if got is None else got.value
        value = max(1, min(current, self.held.get(key, 1)) // 2)
        self._limits[key] = _Limit(value, now, now)
        return True

    def tick(self, now: float) -> list[K]:
        """Grows by one every limit that has not changed for a window, and lifts those that reach their
        ceiling. Returns the keys that grew or were lifted."""
        grown = []
        for key, got in list(self._limits.items()):
            if now - got.changed_at < self.window:
                continue
            got.value += 1
            got.changed_at = now
            if got.value >= self.ceiling(key):
                del self._limits[key]
            grown.append(key)
        return grown
