"""A durable reminder, and a decision that reserves a truck."""

from datetime import UTC, datetime

from pydantic import BaseModel

from mz_workflows import App, Ctx, Proposal, ReadCtx


class Request(BaseModel):
    id: str


app = App("reminders-1")
requests = app.view("app.requests", "id", Request)
trucks = app.pool("trucks", limit=5)


@app.workflow(over=requests)
async def remind(ctx: Ctx, request: Request) -> int:
    """Sleep until two seconds after the epoch, and return the time of the run that goes on."""
    await ctx.sleep_until(datetime.fromtimestamp(2, UTC))
    return ctx.read_at


def one_truck(request: Request):
    yield trucks.take("all", 1)


@app.decision(over=requests, rules=one_truck)
def approve(ctx: ReadCtx, request: Request) -> Proposal[str]:
    return Proposal("yes", otherwise="no")
