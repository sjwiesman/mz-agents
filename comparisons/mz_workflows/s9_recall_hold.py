"""S9. Hold every recalled order, for as long as it is recalled.

`quality.recalled_orders` is the case relation: each stay of a row in it is a
case, which ends when the row leaves. The hold is a picture of current data, so
the body maintains it, and its action declares its release as `undo=`: a case
that ends because its row left has its hold released with no code here. The
mail to the customer is a decision at a moment, so it is committed and stays
sent.

An order recalled again after its row left is a new case, which holds it and
mails again. `since` is in the hold's args and the mail's purpose, so each
recall is told apart.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import warehouse
from comparisons.mz_workflows.s1_refund import DAY, Email, send_mail
from mz_workflows import Ctx, Idempotent, Retry, Workflow, action, view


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


wf = Workflow("s9_recall_hold", cases=recalled_orders, grace=timedelta(0))


@wf.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    order_id = ctx.key
    await ctx.maintain(hold, Hold(order_id=order_id, since=r.since))
    ctx.commit(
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
