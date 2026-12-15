"""SQL ranks requests. One workflow per studio owns the external reservation."""

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Allocation(BaseModel):
    studio: str
    team: str


app = App("studios-1")
winners = app.view("app.winners", "studio", Allocation, readiness="app.coverage")


@app.action(key=lambda allocation: allocation.studio)
async def reserve(target: Allocation) -> str:
    return target.team


@reserve.update
async def replace(receipt: str, target: Allocation) -> str:
    return target.team


@reserve.undo
async def remove(receipt: str) -> None:
    print("Removed", receipt)


@app.workflow(over=winners, maintain=[reserve])
async def schedule(ctx: Ctx, winner: Allocation) -> str:
    return await ctx.maintain(reserve, winner)
