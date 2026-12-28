"""The price of an order, asked for twice. The second call repeats the first answer."""

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


# The Java and TypeScript versions of this application are called traces.
app = App("traces")
orders = app.view("app.orders", "id", Order)
rates = app.view("app.rates", "zone", Rate)


@app.compute(uses=[rates])
async def price(ctx: Ctx, zone: str) -> int:
    rate = ctx.rows(rates).get(zone)
    return rate.price if rate else 0


@app.workflow(over=orders, uses=[price])
async def total(ctx: Ctx, order: Order) -> int:
    first = await ctx.call(price, order.zone)
    return first + await ctx.call(price, order.zone)
