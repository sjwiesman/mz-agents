"""Exceptions of the SDK.

Two kinds live here. Ordinary exceptions are what workflow code sees and may
catch. `Interrupt` and its subclasses are how a round ends early. They derive
from BaseException, so `except Exception` in workflow code cannot swallow them
(protocol §5.4).
"""

from __future__ import annotations


# --- Seen by workflow code ------------------------------------------------------


class SdkError(Exception):
    """Workflow code used the SDK wrongly, for example reading an undeclared column."""


class ModelError(Exception):
    """A model call's recorded answer is an error."""


class ToolError(Exception):
    """A tool call's recorded answer is an error."""


class EffectFailed(Exception):
    """An effect reached a final state other than confirmed."""

    def __init__(self, effect_id: str, state: str) -> None:
        super().__init__(f"effect {effect_id} is {state}")
        self.effect_id = effect_id
        self.state = state


class EffectUnknown(EffectFailed):
    """The effect's outcome cannot be known; an operator must reconcile it."""


class EffectSuperseded(EffectFailed):
    """Another version of the effect took its key."""


class EffectTimeout(Exception):
    """ctx.confirmed(..., timeout=) passed its deadline first."""


# --- Raised by tool and action bodies to classify failures (protocol §8) ------


class RetryableError(Exception):
    """A transient failure. The runtime retries with the same idempotency key."""


class PermanentError(Exception):
    """A failure retrying cannot fix."""


class UnknownOutcome(Exception):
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
