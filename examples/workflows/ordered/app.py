"""Archive each parcel's scans in source order, waiting at the first gap."""

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Continue, Ctx, Stop


class Parcel(BaseModel):
    parcel: str


class Scan(Parcel):
    ordinal: int
    location: str


app = App("ordered-2")
parcels = app.view("app.parcels", "parcel", Parcel)
scans = app.view("app.scans", "scan_id", Scan)


@app.action(key=lambda scan: f"{scan.parcel}/{scan.ordinal}")
async def deliver(op: ActionCtx, target: Scan) -> int:
    print(f"Archived {op.key} at {target.location}")
    return target.ordinal


async def archive(ctx: Ctx, i: int, acknowledged: int, parcel: str) -> Continue[int] | Stop[int]:
    scan = ctx.rows(scans).get(f"{parcel}/{i + 1}")
    if scan is None:
        return Stop(acknowledged)
    receipt = await ctx.commit(deliver, scan)
    if receipt != i + 1:
        raise ValueError("archive receipt does not match its position")
    return Continue(receipt)


@app.workflow(over=parcels, reads=[scans], loops=[archive], commit=[deliver])
async def progress(ctx: Ctx, row: Parcel) -> int:
    return await ctx.loop("archive", init=0, inputs=row.parcel, transition=archive)
