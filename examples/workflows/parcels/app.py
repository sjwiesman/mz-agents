"""A tracking display needs the latest scan. An audit export needs every scan."""

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Scan(BaseModel):
    event_id: str
    parcel: str
    location: str


app = App("parcels-1")
latest = app.view("app.latest", "parcel", Scan)
events = app.view("app.events", "event_id", Scan)


@app.action(key=lambda scan: scan.parcel)
async def display(target: Scan) -> str:
    return target.location


@display.update
async def replace(receipt: str, target: Scan) -> str:
    return target.location


@display.undo
async def remove(receipt: str) -> None:
    print("Removed", receipt)


@app.action(key=lambda scan: scan.event_id)
async def export_scan(target: Scan) -> str:
    # The archive accepts the immutable event ID as its business key.
    return f"archived/{target.event_id}"


@app.workflow(over=latest, maintain=[display])
async def track(ctx: Ctx, scan: Scan) -> str:
    return await ctx.maintain(display, scan)


@app.workflow(over=events, commit=[export_scan])
async def audit(ctx: Ctx, scan: Scan) -> str:
    return await ctx.commit(export_scan, scan)
