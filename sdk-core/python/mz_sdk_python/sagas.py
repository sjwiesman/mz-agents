"""Run a saga, whose earlier actions are reversed if a later one is refused.

The core decides whether a saga goes on, goes back or waits. This module runs the body and converts its
values.
"""

from collections.abc import Callable
from typing import TYPE_CHECKING

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel, TypeAdapter

from mz_workflows_contracts import dumps, loads

from .actions import EffectUnknown, require_plain
from .codec import encode
from .declarations import Action, Saga
from .planning import Plan, outcome

if TYPE_CHECKING:
    from .worker import Context


class _Stopped(BaseException):
    """Unwinds the body past any `except Exception` in its code. The plan knows why."""


class SagaContext:
    """What the body of a saga can ask for."""

    def __init__(self, ctx: "Context"):
        self._ctx, self._plan = ctx, Plan("saga")

    def commit[T, R](self, action: Action[T, R], target: T) -> R:
        """Do this step and return its receipt, which the next step can use.

        If it is refused, the body stops here and the earlier steps are reversed, the latest first. The
        body never sees the failure. A step that another workflow already committed gives its receipt
        too, and this saga does not reverse it.
        """
        if "proceed" not in self._plan.next:
            raise _Stopped
        effect = self._ctx.commit(action, target)
        answer = self._ctx._settle(effect._handle)
        found = outcome(answer) | {"acquired": answer.acquired}
        self._plan.send("committed", action=action.name, handle=effect._handle, answer=found)
        if "proceed" not in self._plan.next:
            raise _Stopped
        return effect._receipt.validate_json(answer.result, strict=True)


type SagaBody[I, O] = Callable[[SagaContext, I], O]


class BoundSaga[I: BaseModel, O]:
    """A saga with the code that this worker has for it."""

    def __init__(self, saga: Saga[I, O], body: SagaBody[I, O]):
        require_plain(body)
        self.body = body
        self.row: TypeAdapter[I] = TypeAdapter(saga.over.row)
        self.value: TypeAdapter[O] = TypeAdapter(saga.output)

    def run(self, ctx: "Context", raw: str) -> str:
        """Run the body, reverse what the core says, and return how the saga ended."""
        saga, value = SagaContext(ctx), None
        try:
            value = self.body(saga, self.row.validate_json(raw, strict=True))
        except _Stopped:
            pass
        plan = saga._plan
        while reverse := plan.next.get("reverse"):
            compensate = pb.Compensate(token=ctx._token, handle=reverse["handle"])
            undone = ctx._settle(ctx._ask(compensate=compensate).handle)
            plan.send("reversed", answer=outcome(undone))
        # A body that caught _Stopped can still return, but its value counts only if the saga proceeds.
        ((status, found),) = plan.next.items()
        match status:
            case "proceed":
                return dumps({"status": "succeeded", "value": loads(encode(self.value, value))})
            case "pause":
                raise EffectUnknown(found["reason"])
            case _:
                return dumps({"status": status, **found})
