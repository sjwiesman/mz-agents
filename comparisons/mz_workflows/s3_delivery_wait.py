"""S3. Reship, then wait for delivery or seven days.

`rows.until` reads the shipment's status from `support.shipments`, a relation
the carrier integration's table reaches by CDC, with a seven-day deadline. The
waiting run wakes when the row it read changes or the deadline fires. Nothing
polls and nothing in the endpoint holds the wait.

The reship and the mail are decisions taken once, so both are committed. The
body returns `ctx.end(purpose)` once it has mailed, which ends the case.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import carrier
from comparisons.mz_workflows.s1_refund import DAY, Email, send_mail
from mz_workflows import Ctx, Idempotent, Retry, Workflow, action, view

DELIVERY_DEADLINE = timedelta(days=7)


class ShipmentRow(BaseModel):
    status: Literal["in_transit", "delivered", "lost"]


shipments = view("support.shipments", key="tracking_no", row=ShipmentRow)


class ReshipCase(BaseModel):
    ticket_id: str
    order_id: str
    customer_id: str


class Reship(BaseModel):
    order_id: str


@action(
    "carrier.reship",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)),
)
async def reship(args: Reship, idempotency_key: str) -> str:
    return await carrier.reship(args.order_id, idempotency_key)


TEXT = {
    "survey": ("How did we do?", "Your replacement arrived. Tell us how we did."),
    "apology": ("Sorry for the delay", "Your replacement is late. We are on it."),
}

wf = Workflow("s3_delivery_wait")


@wf.run
async def follow_up(ctx: Ctx, c: ReshipCase) -> str:
    # The reship's result is its tracking number. A failed or unknown reship fails
    # the run, for an operator.
    tracking_no = await ctx.commit(reship, Reship(order_id=c.order_id))
    row = await ctx.rows(shipments).until(tracking_no, lambda s: s.status == "delivered", timeout=DELIVERY_DEADLINE)
    purpose = "survey" if row else "apology"
    subject, body = TEXT[purpose]
    ctx.commit(
        send_mail, Email(ref=c.ticket_id, purpose=purpose, customer_id=c.customer_id, subject=subject, body=body)
    )
    return ctx.end(purpose)
