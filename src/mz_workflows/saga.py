"""Sequential, receipt-driven compensation over immutable workflow commands."""

import inspect
from functools import wraps
from typing import Literal, get_type_hints

from pydantic import BaseModel, TypeAdapter, create_model

from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, EffectUnknown, View, Workflow
from mz_workflows.sdk.worker import Ctx, EffectHandle
from mz_workflows_contracts.protocol import runtime_pb2 as pb


class Succeeded[T](BaseModel):
    """Every step of a saga went through. value has what the body returned."""

    status: Literal["succeeded"] = "succeeded"
    value: T


class Compensated(BaseModel):
    """A step of a saga was refused, and every earlier one was reversed.

    failed_action names the action that was refused, and reason says why.
    """

    status: Literal["compensated"] = "compensated"
    failed_action: str
    reason: str


class Blocked(BaseModel):
    """A step of a saga was refused, and reversing an earlier one was refused too.

    Somebody has to finish it. compensation names the action that could not be reversed, and the ones
    before it stay in place. reason says why.
    """

    status: Literal["blocked"] = "blocked"
    failed_action: str
    compensation: str
    reason: str


class Acquisition(BaseModel):
    operation: str
    target: str
    receipt: str


def inverse(action: Action) -> Action:
    async def perform(ctx: ActionCtx, acquired: Acquisition):
        _, key = action.identify(acquired.target)
        undo = action.compensator or action.remover
        assert undo
        return await undo(ActionCtx(ctx.id, ctx.owner, key), action.result.validate_json(acquired.receipt, strict=True))

    return Action(
        action.name + "$compensate",
        "operation",
        perform,
        TypeAdapter(Acquisition),
        TypeAdapter(type(None)),
        action.timeout_ms,
        inverse_of=action,
    )


class _Unknown(BaseException):
    """Stops the saga even if its body catches every Exception."""


class _Refused(BaseException):
    def __init__(self, action: str, reason: str):
        self.action, self.reason = action, reason


class Saga:
    """What the body of an app.saga gets in place of ctx."""

    def __init__(self, ctx: Ctx):
        self._ctx = ctx
        self._stack: list[tuple[Action, int]] = []

    async def commit[T, R](self, action: Action[T, R], target: T) -> R:
        """Do this step and return its receipt. The next step can use the receipt.

        If it is refused, the body stops here and the earlier steps are reversed, the latest first. The
        body never sees the failure, so do not catch EffectFailed. A step that another workflow had
        already committed gives its receipt too, and the saga does not reverse it.
        """
        handle = self._ctx.commit(action, target)
        try:
            value = await handle
        except EffectFailed as exc:
            raise _Refused(action.name, str(exc)) from exc
        except EffectUnknown as exc:
            raise _Unknown from exc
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
    if any(
        app.actions.get(a.name) is not a or a.inverse_of or not (a.local or a.compensator or a.remover) for a in actions
    ):
        raise ValueError("each saga action requires compensation or undo")
    inverses = {}
    for action in actions:
        undo = inverse(action)
        inverses[action] = app.actions.setdefault(undo.name, undo)

    def register(body):
        hints = get_type_hints(body, include_extras=True)
        if not inspect.iscoroutinefunction(body) or "return" not in hints:
            raise ValueError("expected an annotated async saga")
        # The name of Succeeded[...] would put the repr of the constraints into the schema, and that can
        # contain a memory address.
        success = create_model("Succeeded", __base__=Succeeded, value=(hints["return"], ...))

        @wraps(body)
        async def run(ctx, command):
            saga = Saga(ctx)
            try:
                return success.model_validate({"value": await body(saga, command)}, strict=True)
            except _Refused as failure:
                return await saga._unwind(failure, inverses)
            except _Unknown as stopped:
                # Neither the next step nor an inverse is safe until somebody settles this one.
                assert stopped.__cause__
                raise stopped.__cause__ from None

        run.__annotations__ = {**hints, "return": success | Compensated | Blocked}
        return app._register(Workflow, over, (), commit=(*actions, *inverses.values()))(run)

    return register
