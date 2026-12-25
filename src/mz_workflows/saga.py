"""Sequential, receipt-driven compensation over immutable workflow commands.

The core decides whether a saga goes on, goes back or waits. This module runs the body and the handlers
and converts their values.
"""

import inspect
from functools import wraps
from typing import Any, Literal, get_type_hints

from mz_sdk_python.protocol import expansion_pb2
from pydantic import BaseModel, TypeAdapter, create_model

from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, EffectUnknown, View, Workflow
from mz_workflows.sdk.loops import CallPlan
from mz_workflows.sdk.schemas import wire
from mz_workflows.sdk.worker import Ctx, EffectHandle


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


class _Stopped(BaseException):
    """Unwinds the body even if it catches every Exception. The core knows why."""


def _outcome(handle: EffectHandle) -> dict[str, Any]:
    """What came of an awaited handle, as the core takes it."""
    answer = handle.answer
    assert answer is not None
    terminal = answer.WhichOneof("terminal")
    assert terminal, "an awaited handle has an answer"
    return {terminal: getattr(answer, terminal), "acquired": answer.acquired}


class Saga:
    """What the body of an app.saga gets in place of ctx."""

    def __init__(self, ctx: Ctx):
        self._ctx, self._plan = ctx, CallPlan("saga")
        # The commits by the number that the core knows them by.
        self._commits: dict[int, EffectHandle] = {}

    async def commit[T, R](self, action: Action[T, R], target: T) -> R:
        """Do this step and return its receipt. The next step can use the receipt.

        If it is refused, the body stops here and the earlier steps are reversed, the latest first. The
        body never sees the failure, so do not catch EffectFailed. A step that another workflow had
        already committed gives its receipt too, and the saga does not reverse it.
        """
        if not self._proceeds:
            raise _Stopped
        handle = self._ctx.commit(action, target)
        try:
            value = await handle
        except (EffectFailed, EffectUnknown) as exc:
            self._committed(handle)
            raise _Stopped from exc
        self._committed(handle)
        return value

    @property
    def _proceeds(self) -> bool:
        return "proceed" in self._plan.next

    def _committed(self, handle: EffectHandle):
        """Tell the core what came of a commit."""
        self._commits[handle.id] = handle
        self._plan.send("committed", action=handle.action.name, handle=handle.id, answer=_outcome(handle))

    async def _finish(self, inverses: dict[str, Action]) -> Compensated | Blocked:
        """Carry out what the core decides after a commit without a receipt."""
        while reverse := self._plan.next.get("reverse"):
            undone = self._ctx._compensate(inverses[reverse["action"]], self._commits[reverse["handle"]])
            try:
                await undone
            except (EffectFailed, EffectUnknown):
                pass
            self._plan.send("reversed", answer=_outcome(undone))
        ((status, found),) = self._plan.next.items()
        match status:
            case "compensated":
                return Compensated(**found)
            case "blocked":
                return Blocked(**found)
            case "pause":
                raise EffectUnknown(found["reason"])
            case _:
                raise AssertionError("the saga can go on")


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
        inverses[action.name] = app.actions.setdefault(undo.name, undo)

    def register(body):
        hints = get_type_hints(body, include_extras=True)
        if not inspect.iscoroutinefunction(body) or "return" not in hints:
            raise ValueError("expected an annotated async saga")
        # The name of Succeeded[...] would put the repr of the constraints into the schema, and that can
        # contain a memory address.
        success = create_model("Succeeded", __base__=Succeeded, value=(hints["return"], ...))

        @wraps(body)
        async def run(ctx, command):
            saga, value = Saga(ctx), None
            try:
                value = await body(saga, command)
            except _Stopped:
                pass
            # A body that caught _Stopped can still return, but its value does not count.
            if saga._proceeds:
                return success.model_validate({"value": value}, strict=True)
            return await saga._finish(inverses)

        run.__annotations__ = {**hints, "return": success | Compensated | Blocked}
        fn = app._register(Workflow, over, (), commit=(*actions, *inverses.values()))(run)
        value = TypeAdapter(hints["return"])
        app.sagas[fn.name] = lambda: expansion_pb2.Saga(
            name=fn.name, over=over.name, value=wire(value), actions=[action.name for action in actions]
        )
        return fn

    return register
