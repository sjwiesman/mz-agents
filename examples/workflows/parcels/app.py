"""A tracking display needs the latest scan. An audit export needs every scan."""

from pydantic import BaseModel

from mz_workflows import App, Ctx, Operation


class Scan(BaseModel):
    event_id: str
    parcel: str
    location: str


app = App("parcels-1")
latest = app.view("app.latest", "parcel", Scan)
events = app.view("app.events", "event_id", Scan)


@app.action("maintain", key=lambda scan: scan.parcel)
async def display(op: Operation[Scan, str]) -> str:
    return op.target.location if op.target else "removed"


@app.action("commit", key=lambda scan: scan.event_id)
async def export_scan(op: Operation[Scan, str]) -> str:
    # The archive accepts the immutable event ID as its business key.
    return f"archived/{op.key}"


@app.workflow(over=latest, actions=[display])
async def track(ctx: Ctx, scan: Scan) -> str:
    return await ctx.maintain(display, scan)


@app.workflow(over=events, actions=[export_scan])
async def audit(ctx: Ctx, scan: Scan) -> str:
    return await ctx.commit(export_scan, scan)
