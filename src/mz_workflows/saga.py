"""Sequential, receipt-driven compensation over immutable workflow commands."""

import inspect
from functools import wraps
from typing import Literal, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, View
from mz_workflows.sdk.policy import Quotes, quotes
from mz_workflows.sdk.worker import Ctx, EffectHandle


class Succeeded[T](BaseModel):
    status: Literal["succeeded"] = "succeeded"
    value: T


class Compensated(BaseModel):
    status: Literal["compensated"] = "compensated"
    failed_action: str
    reason: str


class Blocked(BaseModel):
    status: Literal["blocked"] = "blocked"
    failed_action: str
    compensation: str
    reason: str


class Acquisition(BaseModel):
    operation: str
    target: str
    receipt: str


class Compensation(Action[Acquisition, None]):
    def charges(self, owner: str, value: Acquisition) -> Quotes:
        """Meter the original target without repeating the business charge."""
        assert self.inverse_of
        target = self.inverse_of.payload.validate_json(value.target, strict=True)
        return quotes(owner, target, calls=self.calls)


def inverse(action: Action) -> Action:
    async def perform(ctx: ActionCtx, acquired: Acquisition):
        _, key = action.identify(acquired.target)
        undo = action.compensator or action.remover
        assert undo
        return await undo(ActionCtx(ctx.id, ctx.owner, key), action.result.validate_json(acquired.receipt, strict=True))

    return Compensation(
        action.name + "$compensate",
        lambda a: a.operation,
        perform,
        TypeAdapter(Acquisition),
        TypeAdapter(type(None)),
        None,
        action.calls,
        action.timeout_ms,
        inverse_of=action,
    )


class _Refused(BaseException):
    def __init__(self, action: str, reason: str):
        self.action, self.reason = action, reason


class Saga:
    """Each replay reconstructs the owned prefix from the same command and receipts."""

    def __init__(self, ctx: Ctx):
        self._ctx = ctx
        self._stack: list[tuple[Action, int]] = []

    async def commit[T, R](self, action: Action[T, R], target: T) -> R:
        handle = self._ctx.commit(action, target)
        try:
            value = await handle
        except EffectFailed as exc:
            raise _Refused(action.name, str(exc)) from exc
        assert handle.answer
        if handle.answer.acquired:
            self._stack.append((action, handle.id))
        return value

    async def _unwind(self, failure: _Refused, inverses: dict[Action, Action]):
        for action, identifier in reversed(self._stack):
            try:
                await EffectHandle(self._ctx, inverses[action], pb.Fact(compensate=identifier))
            except EffectFailed as exc:
                return Blocked(failed_action=failure.action, compensation=action.name, reason=str(exc))
        return Compensated(failed_action=failure.action, reason=failure.reason)


def register_saga(app: App, over: View, actions: tuple[Action, ...]):
    if any(a.applied_by for a in actions):
        raise ValueError("externally applied allocations cannot be compensated locally")
    if any(app.actions.get(a.name) is not a or not (a.allocation or a.compensator or a.remover) for a in actions):
        raise ValueError("each saga action requires compensation or undo")
    inverses = {}
    for action in actions:
        undo = inverse(action)
        inverses[action] = app.actions.setdefault(undo.name, undo)

    def register(body):
        hints = get_type_hints(body)
        if not inspect.iscoroutinefunction(body) or "return" not in hints:
            raise ValueError("expected an annotated async saga")
        success = Succeeded[hints["return"]]  # ty: ignore[invalid-type-form]

        @wraps(body)
        async def run(ctx, command):
            saga = Saga(ctx)
            try:
                return success.model_validate({"value": await body(saga, command)}, strict=True)
            except _Refused as failure:
                return await saga._unwind(failure, inverses)

        run.__annotations__ = {**hints, "return": success | Compensated | Blocked}
        return app._register(over, (), (), (), (), commit=(*actions, *inverses.values()))(run)

    return register
