"""Exceptions of the SDK.

Every exception workflow code can see derives from `MzAgentsError`:

- `UsageError`: the SDK was used wrongly (an undeclared column, a set in a value).
- `ModelError`, `ToolError`: a model or tool call's recorded answer is an error.
- `EffectError` and its subclasses: `await ctx.confirmed(...)` did not end in
  `confirmed`.
- `RetryableError`, `PermanentError`, `OutcomeUnknownError`: raised *by* tool
  and action bodies to classify their own failures (protocol §8).

`Interrupt` and its subclasses are how a round ends early. They derive from
BaseException, so `except Exception` in workflow code cannot swallow them
(protocol §5.4).
"""

from __future__ import annotations


class MzAgentsError(Exception):
    """Base of every exception the SDK raises to user code."""


class UsageError(MzAgentsError):
    """Workflow code used the SDK wrongly, for example reading an undeclared column."""


# --- Seen by workflow code ------------------------------------------------------


class ModelError(MzAgentsError):
    """A model call's recorded answer is an error."""


class ToolError(MzAgentsError):
    """A tool call's recorded answer is an error."""


class EffectError(MzAgentsError):
    """An awaited effect did not end confirmed. `state` is its final state."""

    def __init__(self, effect_id: str, state: str, message: str | None = None) -> None:
        super().__init__(message or f"effect {effect_id} is {state}")
        self.effect_id = effect_id
        self.state = state


class EffectFailedError(EffectError):
    """The effect failed."""


class EffectUnknownError(EffectError):
    """The effect's outcome cannot be known; an operator must reconcile it."""


class EffectSupersededError(EffectError):
    """Another issue of the effect took its key."""


class EffectTimeoutError(EffectError, TimeoutError):
    """`ctx.confirmed(..., timeout=)` passed its deadline before the effect settled."""


# --- Raised by tool and action bodies to classify failures (protocol §8) ------


class RetryableError(MzAgentsError):
    """A transient failure. The runtime retries with the same idempotency key."""


class PermanentError(MzAgentsError):
    """A failure retrying cannot fix."""


class OutcomeUnknownError(MzAgentsError):
    """The request may or may not have taken effect."""


# --- Round control (internal) ---------------------------------------------------


class Interrupt(BaseException):
    """Ends a round. Never catch this in workflow code."""


class NeedKeys(Interrupt):
    """The step touched keys missing from the snapshot (status `needs`)."""

    def __init__(self, keys: list[str]) -> None:
        super().__init__(f"needs {keys}")
        self.keys = keys


class Suspend(Interrupt):
    """The step awaits a key known to be absent (status `pending`)."""
