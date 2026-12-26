"""Hold a seat for each request, and release it once the request is gone."""

from datetime import timedelta

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed


class Request(BaseModel):
    id: str


app = App("holds-1")
requests = app.view("app.requests", "id", Request)


@app.action(key="id", timeout=timedelta(seconds=10))
async def reserve(request: Request) -> str:
    return f"seat-{request.id}"


@reserve.undo
async def release(ctx: ActionCtx, receipt: str) -> None:
    if receipt != f"seat-{ctx.key}":
        raise ValueError("the receipt is for another seat")


@app.workflow(over=requests, maintain=[reserve])
async def hold(ctx: Ctx, request: Request) -> str:
    try:
        return await ctx.maintain(reserve, request)
    except EffectFailed:
        return "refused"
