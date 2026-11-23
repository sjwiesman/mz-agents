"""Native exceptions translated from structured core outcomes."""

from typing import Any


class MzAgentsError(Exception):
    def __init__(self, message: str, *, kind: str | None = None, data: dict | None = None) -> None:
        super().__init__(message)
        self.kind = kind or type(self).__name__
        self.data = data or {}


class UsageError(MzAgentsError):
    pass


class EffectError(MzAgentsError):
    @property
    def effect_id(self) -> str:
        return self.data["effect_id"]

    @property
    def issue(self) -> int:
        return self.data["issue"]


class EffectFailedError(EffectError):
    pass


class EffectUndoneError(EffectFailedError):
    pass


class PermanentError(MzAgentsError):
    pass


class RetryableError(MzAgentsError):
    pass


class OutcomeUnknownError(MzAgentsError):
    pass


class RoundStop(BaseException):
    def __init__(self, outcome: dict) -> None:
        self.outcome = outcome


class ModelError(MzAgentsError):
    pass


class ToolError(MzAgentsError):
    pass


class EffectUnknownError(EffectError):
    pass


class EffectSupersededError(EffectError):
    pass


class EffectTimeoutError(EffectError, TimeoutError):
    pass


class ChildFailedError(MzAgentsError):
    pass


class ChildInputMismatchError(MzAgentsError):
    pass


class StepInputChangedError(MzAgentsError):
    pass


class ChildTimeoutError(MzAgentsError, TimeoutError):
    pass


class SignalTimeoutError(MzAgentsError, TimeoutError):
    pass


class ToolTimeoutError(MzAgentsError, TimeoutError):
    pass


def from_core(error: dict[str, Any]) -> MzAgentsError:
    kind = error["type"]
    cls = {
        cls.__name__: cls
        for cls in (
            UsageError,
            EffectFailedError,
            EffectUndoneError,
            EffectUnknownError,
            EffectSupersededError,
            EffectTimeoutError,
            ModelError,
            ToolError,
            ChildFailedError,
            ChildInputMismatchError,
            ChildTimeoutError,
            SignalTimeoutError,
            ToolTimeoutError,
            StepInputChangedError,
        )
    }.get(kind, MzAgentsError)
    return cls(error["message"], kind=kind, data=error.get("data"))
