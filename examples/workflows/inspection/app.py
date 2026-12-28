"""Mark every failed check immediately preceded by another failure."""

from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, Iteration, Stop


class Batch(BaseModel):
    batch: str


class Reading(BaseModel):
    failed: bool


class Progress(BaseModel):
    inspected: int = 0
    previous_failed: bool = False


app = App("inspection-1")
batches = app.view("app.batches", "batch", Batch)
readings = app.view("app.readings", "sample", Reading)


@app.action(key="self")
async def flag(target: str) -> str:
    return "flagged"


@flag.undo
async def remove(receipt: str) -> None:
    print("Removed", receipt)


@app.loop(uses=[readings], maintain=[flag])
async def inspect(ctx: Ctx, i: int, state: Progress, batch: str) -> Iteration[Progress]:
    key = f"{batch}/{i}"
    sample = ctx.rows(readings).get(key)
    if sample is None:
        return Stop(state)
    if sample.failed and state.previous_failed:
        ctx.maintain(flag, key)
    # One bit of history determines every future flag. After a correction,
    # the next unchanged sample restores the original continuation.
    return Continue(Progress(inspected=i + 1, previous_failed=sample.failed))


@app.workflow(over=batches, uses=[inspect], maintain=[flag])
async def progress(ctx: Ctx, row: Batch) -> int:
    result = await ctx.loop(inspect, init=Progress(), inputs=row.batch)
    return result.inspected
