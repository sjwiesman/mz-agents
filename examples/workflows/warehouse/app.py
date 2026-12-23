"""Reserve stock locally and reconcile when a warehouse applies a purchase."""

from datetime import timedelta

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Ctx, EffectFailed


class Order(BaseModel):
    order_id: str
    sku: str
    units: PositiveInt


app = App("warehouse")
orders = app.view("app.orders", "id", Order)

# The demo's warehouse stands in for an external service shared by all workers.
warehouse = {"drive": 10}


@app.observable(ttl=timedelta(seconds=30))
async def available(sku: str) -> int:
    return warehouse[sku]


inventory = app.pool("stock", over=available)


@app.action(key=lambda order: order.order_id)
async def purchase(order: Order) -> str:
    if warehouse[order.sku] < order.units:
        raise EffectFailed("insufficient warehouse stock")
    warehouse[order.sku] -= order.units
    return order.order_id


@app.allocation(applied_by=purchase)
def stock(order: Order):
    yield inventory.take(order.sku, order.units)


@app.workflow(over=orders, commit=[stock, purchase])
async def fulfill(ctx: Ctx, order: Order) -> str:
    try:
        await ctx.commit(stock, order)
        await ctx.commit(purchase, order)
        return "purchased"
    except EffectFailed:
        return "declined"
