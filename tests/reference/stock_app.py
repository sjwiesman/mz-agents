"""Inventory workflows exercising the installed SDK and a local action executor."""

from pydantic import BaseModel, Field, PositiveInt

from mz_workflows import App, Continue, Ctx, EffectFailed, Stop
from mz_workflows.saga import Saga


class Cart(BaseModel):
    id: str
    items: dict[str, PositiveInt] = Field(min_length=1)


class Order(BaseModel):
    cart: Cart
    paid: bool = False


calls: list[str] = []
app = App("stock-test")


# The test schema binds this action's typed cart to allocation_legs.
# No local operation may ever leave Materialize as a provider request.
@app.action(key=lambda cart: cart.id)
async def stock(cart: Cart) -> Cart:
    raise AssertionError("unexpected stock dispatch")


@stock.update
async def resize(receipt: Cart, cart: Cart) -> Cart:
    raise AssertionError("unexpected stock replacement")


@stock.undo
async def release(receipt: Cart) -> None:
    raise AssertionError("unexpected stock release")


@app.action(key=str)
async def label(key: str) -> str:
    calls.append(key)
    if key.startswith("bad"):
        raise EffectFailed("invalid destination")
    return key


@label.undo
async def void(receipt: str) -> None:
    calls.append("void/" + receipt)


orders = app.view("app.orders", "id", Order)


@app.workflow(over=orders, maintain=[stock], commit=[stock])
async def fulfill(ctx: Ctx, order: Order) -> str:
    try:
        if order.paid:
            await ctx.commit(stock, order.cart)
            return "committed"
        await ctx.maintain(stock, order.cart)
        return "held"
    except EffectFailed:
        return "rejected" if order.paid else "backordered"


parallel = app.view("app.parallel", "id", Cart)


@app.workflow(over=parallel, maintain=[stock], commit=[label])
async def pack(ctx: Ctx, cart: Cart) -> str:
    try:
        held, tracking = await ctx.all(ctx.maintain(stock, cart), ctx.commit(label, cart.id))
        return held.id + "/" + tracking
    except EffectFailed:
        return "short"


shipments = app.view("app.shipments", "id", Cart)


@app.saga(over=shipments, actions=[stock, label])
async def ship(saga: Saga, cart: Cart) -> str:
    await saga.commit(stock, cart)
    return await saga.commit(label, cart.id)


lots = app.view("app.lots", "id", Cart)


async def line(ctx: Ctx, i: int, state: int, cart: Cart) -> Continue[int] | Stop[int]:
    sku = sorted(cart.items)[i]
    part = Cart(id=f"{cart.id}/{sku}", items={sku: cart.items[sku]})
    try:
        await ctx.maintain(stock, part)
        state += 1
    except EffectFailed:
        pass
    return Stop(state) if i + 1 == len(cart.items) else Continue(state)


@app.workflow(over=lots, maintain=[stock], loops=[line])
async def pick(ctx: Ctx, cart: Cart) -> int:
    return await ctx.loop("lines", init=0, inputs=cart, transition=line)
