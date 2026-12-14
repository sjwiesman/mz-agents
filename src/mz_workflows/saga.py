"""Sequential, receipt-driven compensation over immutable workflow commands."""

import inspect
from typing import Literal, get_type_hints

from pydantic import BaseModel, TypeAdapter

from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, Operation, View, encode
from mz_workflows.sdk.worker import Ctx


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


def inverse(action: Action) -> Action:
    async def perform(op: Operation):
        acquired = op.target
        assert acquired
        _, key = action.bind(op.owner, acquired.target)
        undo = action.compensator or action.remover
        assert undo
        return await undo(ActionCtx(op.id, op.owner, key), action.result.validate_json(acquired.receipt, strict=True))

    return Action(
        action.name + "$compensate",
        lambda a: a.operation,
        perform,
        TypeAdapter(Acquisition),
        TypeAdapter(type(None)),
        None,
        action.calls,
        action.retry,
        inverse_of=action,
    )


class _Refused(BaseException):
    def __init__(self, action: str, reason: str):
        self.action, self.reason = action, reason


class Saga:
    """Each replay reconstructs the owned prefix from the same command and receipts."""

    def __init__(self, ctx: Ctx):
        self._ctx = ctx
        self._stack: list[tuple[Action, Acquisition]] = []
        self._keys: set[str] = set()

    async def commit[T, R](self, action: Action[T, R], target: T) -> R:
        handle = self._ctx.commit(action, target)
        resource, _ = action.bind("", handle.payload)
        if resource in self._keys:
            raise ValueError("duplicate saga obligation")
        self._keys.add(resource)
        try:
            value = await handle
        except EffectFailed as exc:
            raise _Refused(action.name, str(exc)) from exc
        if handle.acquired_operation:
            self._stack.append(
                (
                    action,
                    Acquisition(
                        operation=handle.acquired_operation, target=handle.payload, receipt=encode(action.result, value)
                    ),
                )
            )
        return value

    async def _unwind(self, failure: _Refused, inverses: dict[Action, Action]):
        for action, acquisition in reversed(self._stack):
            try:
                await self._ctx.commit(inverses[action], acquisition)
            except EffectFailed as exc:
                return Blocked(failed_action=failure.action, compensation=action.name, reason=str(exc))
        return Compensated(failed_action=failure.action, reason=failure.reason)


def register_saga(app: App, over: View, actions: tuple[Action, ...]):
    if any(app.actions.get(a.name) is not a or not (a.compensator or a.remover) for a in actions):
        raise ValueError("each saga action requires compensation or undo")
    inverses = {}
    for action in actions:
        undo = inverse(action)
        inverses[action] = app.actions.setdefault(undo.name, undo)

    def register(body):
        params = list(inspect.signature(body).parameters.values())
        hints = get_type_hints(body)
        if (
            not inspect.iscoroutinefunction(body)
            or "return" not in hints
            or len(params) != 2
            or hints.get(params[1].name) is not over.model
            or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params)
        ):
            raise ValueError("expected an async saga with a driver argument")
        success = Succeeded[hints["return"]]  # ty: ignore[invalid-type-form]

        async def run(ctx, command):
            saga = Saga(ctx)
            try:
                return success.model_validate({"value": await body(saga, command)}, strict=True)
            except _Refused as failure:
                return await saga._unwind(failure, inverses)

        run.__name__ = body.__name__
        run.__annotations__ = {"command": over.model, "return": success | Compensated | Blocked}
        return app._register(over, (), (), (), (), commit=(*actions, *inverses.values()), saga=True)(run)

    return register
