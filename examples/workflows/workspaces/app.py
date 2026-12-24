"""Keep the existing workspace when a trial becomes permanent."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx


class Subscription(BaseModel):
    workspace: str
    plan: Literal["trial", "paid", "closed"]


app = App("workspaces-1")
subscriptions = app.view("app.subscriptions", "workspace", Subscription)


@app.action(key="self")
async def provision(ctx: ActionCtx, workspace: str) -> str:
    print("Provisioning", workspace)
    return ctx.id


@provision.undo
async def remove(receipt: str) -> None:
    print("Removing trial", receipt)


@app.workflow(over=subscriptions, maintain=[provision], commit=[provision])
async def access(ctx: Ctx, row: Subscription) -> str | None:
    if row.plan == "closed":
        return None
    if row.plan == "paid":
        return await ctx.commit(provision, row.workspace)
    return await ctx.maintain(provision, row.workspace, promote_after=timedelta(days=90))
