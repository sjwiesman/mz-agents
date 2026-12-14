"""A fixed itinerary that needs ordered cancellation on definitive failure."""

from pydantic import BaseModel

from mz_workflows import App, Ctx, EffectFailed, Operation
from mz_workflows.journal import Entry, Journal
from mz_workflows.saga import SagaResult, Stage, run_saga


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


@app.action("commit", key=lambda b: f"{b.trip}/{b.leg}")
async def reserve(op: Operation[Booking, Voucher]) -> Voucher:
    assert op.target
    if op.target.item == "sold-out":
        raise EffectFailed("unavailable")
    return Voucher(key=op.key, reference=op.id, refundable=op.target.item != "locked")


@app.action("commit", key=lambda voucher: voucher.key)
async def release(op: Operation[Voucher, str]) -> str:
    assert op.target
    if not op.target.refundable:
        raise EffectFailed("manual cancellation required")
    print("Cancelled", op.key)
    return op.target.reference


@app.workflow(over=orders.entries, actions=[reserve, release])
async def book(ctx: Ctx, order: Entry) -> SagaResult:
    # The ordinal is unique within the stream. Include both in every
    # obligation so independent streams can reuse the same request ID.
    rail, room, car = order.body.split(",")
    plan = [
        Stage(reserve, Booking(trip=f"{order.stream}/{order.ordinal}", leg=leg, item=item), release)
        for leg, item in (("rail", rail), ("room", room), ("car", car))
    ]
    return await run_saga(ctx, plan)
