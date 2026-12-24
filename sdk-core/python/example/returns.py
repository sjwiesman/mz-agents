"""Count items in a loop. Reverse the pick if the carrier refuses shipment."""

import sys
from pathlib import Path

from mz_sdk_python import ActionContext, Context, EffectRefused, Worker
from mz_sdk_python.declarations import Action, Application, Loop, Saga, View, Workflow, build
from mz_sdk_python.loops import Continue, Stop
from mz_sdk_python.sagas import SagaContext
from pydantic import BaseModel


class Order(BaseModel, frozen=True):
    id: str


ORDERS = View("app.orders", Order, "id")
ITEMS = Loop("items", int, int)
COUNT = Workflow("count", ORDERS, int, calls=(ITEMS,))
PICK = Action("pick", Order, str, key="id", compensate=True)
SEND = Action("send", Order, str, key="id", compensate=True)
PACK = Saga("pack", ORDERS, str, actions=(PICK, SEND))
APPLICATION = Application("returns-1", (COUNT, PACK))


def returns_worker() -> Worker:
    worker = Worker()

    @worker.loop(ITEMS)
    def items(ctx: Context, position: int, state: int, limit: int) -> Continue[int] | Stop[int]:
        return Stop(state + 1) if position + 1 == limit else Continue(state + 1)

    @worker.workflow
    def count(ctx: Context, row: Order) -> int:
        return ctx.loop(ITEMS, 0, 3)

    @worker.saga(PACK)
    def pack(saga: SagaContext, row: Order) -> str:
        saga.commit(PICK, row)
        return saga.commit(SEND, row)

    def closed(request: ActionContext, order: Order) -> str:
        raise EffectRefused("closed")

    worker.action(PICK, apply=lambda request, order: order.id, compensate=lambda request, receipt: None)
    worker.action(SEND, apply=closed, compensate=lambda request, receipt: None)
    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        returns_worker().serve(path.read_bytes(), sys.argv[2])
