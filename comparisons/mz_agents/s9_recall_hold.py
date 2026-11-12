"""S9. Hold every recalled order, for as long as it is recalled.

`quality.recalled_orders` is the case relation: a row starts a case, and
deleting the row ends it. The hold declares its release as `undo=`, so a case
that ends has its hold released with no code here. An order that is recalled
again is a new row and the same case ID. `since` is in the hold's args, so the
second recall is a different effect from the released one.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import warehouse
from comparisons.mz_agents.s1_refund import DAY, Email, send_mail
from mz_agents.sdk import Ctx, Idempotent, Retry, Workflow, action, view

RECALL_WINDOW = timedelta(days=365)


class Recalled(BaseModel):
    customer_id: str
    since: str


class Hold(BaseModel):
    order_id: str
    since: str


recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)


@action("warehouse.release", key=("order_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def release(args: Hold, idempotency_key: str) -> None:
    await warehouse.release(args.order_id, idempotency_key)


@action(
    "warehouse.hold",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=release,
)
async def hold(args: Hold, idempotency_key: str) -> None:
    await warehouse.hold(args.order_id, idempotency_key)


wf = Workflow("s9_recall_hold", cases=recalled_orders)


@wf.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    ctx.keep_open(RECALL_WINDOW)
    order_id = ctx.key
    await ctx.act(hold, Hold(order_id=order_id, since=r.since))
    ctx.act(
        send_mail,
        Email(
            ref=order_id,
            purpose=f"recall:{r.since}",
            customer_id=r.customer_id,
            subject="Your order is on hold",
            body="A product in your order was recalled. We are holding the shipment.",
        ),
    )
    return "held"
