"""An itinerary that needs ordered cancellation on definitive failure."""

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, EffectFailed, Saga
from mz_workflows.journal import Entry, Journal


class Booking(BaseModel):
    trip: str
    leg: str
    item: str


class Voucher(BaseModel):
    key: str
    reference: str
    refundable: bool


app = App("itinerary-1")
orders = Journal(app)


@app.action(key=lambda b: f"{b.trip}/{b.leg}")
async def reserve(ctx: ActionCtx, booking: Booking) -> Voucher:
    if booking.item == "sold-out":
        raise EffectFailed("unavailable")
    return Voucher(key=ctx.key, reference=ctx.id, refundable=booking.item != "locked")


@reserve.undo
async def release(voucher: Voucher) -> None:
    print("Released temporary hold", voucher.key)


@reserve.compensate
async def cancel(voucher: Voucher) -> None:
    if not voucher.refundable:
        raise EffectFailed("manual cancellation required")
    print("Cancelled booking", voucher.key)


@app.saga(over=orders.entries, actions=[reserve])
async def book(saga: Saga, order: Entry) -> list[str]:
    trip = f"{order.stream}/{order.ordinal}"
    rail, room, car = order.body.split(",")
    booked = []
    for leg, item in zip(("rail", "room", "car"), (rail, room, car), strict=True):
        voucher = await saga.commit(reserve, Booking(trip=trip, leg=leg, item=item))
        booked.append(voucher.key)
    return booked
