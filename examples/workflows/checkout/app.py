"""Reserve every item and the buyer's credit together until payment or cancellation."""

from pydantic import BaseModel, Field, PositiveInt

from mz_workflows import App, Ctx, EffectFailed


class Inventory(BaseModel):
    units: int


class Account(BaseModel):
    credit_cents: int


class Cart(BaseModel):
    id: str
    buyer: str
    lines: dict[str, PositiveInt] = Field(min_length=1)
    total_cents: PositiveInt


class Order(BaseModel):
    cart: Cart
    paid: bool


app = App("checkout")
orders = app.view("app.orders", "id", Order)
inventory = app.view("app.inventory", "sku", Inventory, live=["units"])
accounts = app.view("app.accounts", "buyer", Account, live=["credit_cents"])
stock = app.pool("stock", over=inventory, limit="units")
credit = app.pool("credit", over=accounts, limit="credit_cents")


@app.allocation(key=lambda cart: cart.id)
def checkout(cart: Cart):
    for sku, units in cart.lines.items():
        yield stock.take(sku, units)
    yield credit.take(cart.buyer, cart.total_cents)


@app.workflow(over=orders, maintain=[checkout], commit=[checkout])
async def fulfill(ctx: Ctx, order: Order) -> str:
    try:
        if order.paid:
            await ctx.commit(checkout, order.cart)
            return "confirmed"
        await ctx.maintain(checkout, order.cart)
        return "reserved"
    except EffectFailed:
        return "declined" if order.paid else "backordered"
