"""The journal settles a sale before any worker handles it."""

from mz_workflows import App, Ctx
from mz_workflows.journal import Entry, Journal

app = App("seats-1")
seats = Journal(app)


@app.workflow(over=seats.entries)
async def decision(ctx: Ctx, request: Entry) -> str:
    return "won" if request.ordinal == 1 else "lost"
