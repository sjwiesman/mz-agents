"""Count items in a loop. Reverse the pick if the carrier refuses the shipment."""

from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, EffectFailed, Iteration, Saga, Stop


class Order(BaseModel):
    id: str


app = App("returns-1")
orders = app.view("app.orders", "id", Order)


@app.loop()
async def items(ctx: Ctx, position: int, state: int, limit: int) -> Iteration[int]:
    return Stop(state + 1) if position + 1 == limit else Continue(state + 1)


@app.workflow(over=orders, uses=[items])
async def count(ctx: Ctx, order: Order) -> int:
    return await ctx.loop(items, init=0, inputs=3)


@app.action(key="id")
async def pick(order: Order) -> str:
    return order.id


@pick.compensate
async def put_back(receipt: str) -> None:
    """Return the item to its shelf, which needs no work here."""


@app.action(key="id")
async def send(order: Order) -> str:
    raise EffectFailed("closed")


@send.compensate
async def recall(receipt: str) -> None:
    """Never runs, because no shipment is accepted."""


@app.saga(over=orders, actions=[pick, send])
async def pack(saga: Saga, order: Order) -> str:
    await saga.commit(pick, order)
    return await saga.commit(send, order)
