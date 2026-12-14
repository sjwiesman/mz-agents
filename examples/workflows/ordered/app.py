"""One incremental cursor per stream. Each receipt authorizes its own successor."""

from mz_workflows import App, Continue, Ctx, Operation, Stop
from mz_workflows.journal import Entry, Journal, Stream

app = App("ordered-1")
log = Journal(app)


@app.action("commit", key=lambda item: f"{item.stream}/{item.ordinal}")
async def deliver(op: Operation[Entry, int]) -> int:
    assert op.target is not None
    print(f"Archived {op.key} at {op.target.body}")
    return op.target.ordinal


async def archive(ctx: Ctx, i: int, acknowledged: int, stream: str) -> Continue[int] | Stop[int]:
    current = log.get(ctx, stream, i + 1)
    if current is None:
        return Stop(acknowledged)
    receipt = await ctx.commit(deliver, current)
    if receipt != i + 1:
        raise ValueError("archive receipt does not match its position")
    return Continue(receipt)


@app.workflow(over=log.streams, reads=[log.entries], loops=[archive], actions=[deliver])
async def progress(ctx: Ctx, row: Stream) -> int:
    return await ctx.loop("archive", init=0, inputs=row.stream, transition=archive)
