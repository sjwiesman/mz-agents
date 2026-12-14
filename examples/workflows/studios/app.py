"""SQL ranks requests. One workflow per studio owns the external reservation."""

from pydantic import BaseModel

from mz_workflows import App, Ctx, Operation


class Allocation(BaseModel):
    studio: str
    team: str


app = App("studios-1")
winners = app.view("app.winners", "studio", Allocation, readiness="app.coverage")


@app.action("maintain", key=lambda allocation: allocation.studio)
async def reserve(op: Operation[Allocation, str]) -> str:
    # A real calendar replaces op.previous using the same slot and checks op.sequence.
    return op.target.team if op.target else "released"


@app.workflow(over=winners, actions=[reserve])
async def schedule(ctx: Ctx, winner: Allocation) -> str:
    return await ctx.maintain(reserve, winner)
