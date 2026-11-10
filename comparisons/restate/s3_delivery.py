"""S3. Reship, then wait for delivery or apologize after seven days.

The carrier integration cannot call Restate, so the workflow polls the
shipments table with a durable sleep between reads. Each poll costs one timer,
one resume of the suspended workflow (which replays its journal), one database
query and two journal entries. At POLL_INTERVAL = 10 minutes a case that never
arrives makes 1,008 polls and ends with about 2,000 journal entries.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import timedelta

import restate
from restate import WorkflowContext

from comparisons.common.services import carrier, db, mail

DELIVERY_WINDOW = timedelta(days=7)
POLL_INTERVAL = timedelta(minutes=10)
POLLS = math.ceil(DELIVERY_WINDOW / POLL_INTERVAL)


@dataclass
class ReshipRequest:
    ticket_id: str
    order_id: str
    customer_id: str


delivery_followup = restate.Workflow("DeliveryFollowup")


@delivery_followup.main()
async def run(ctx: WorkflowContext, req: ReshipRequest) -> str:
    tracking_no = await ctx.run_typed(
        "reship", carrier.reship, order_id=req.order_id, idempotency_key=f"reship:{req.ticket_id}"
    )
    ctx.set("tracking_no", tracking_no)

    # A fixed poll count instead of a wall-clock deadline keeps the loop
    # deterministic without journaling ctx.time() on every iteration.
    for attempt in range(POLLS + 1):
        status = await ctx.run_typed("check shipment", db.shipment_status, tracking_no=tracking_no)
        if status == "delivered":
            await ctx.run_typed(
                "email survey",
                mail.send,
                to_customer_id=req.customer_id,
                subject="How did we do?",
                body="Your replacement arrived. Tell us how we handled your request.",
            )
            return "delivered"
        if attempt < POLLS:
            await ctx.sleep(POLL_INTERVAL)

    await ctx.run_typed(
        "email apology",
        mail.send,
        to_customer_id=req.customer_id,
        subject="Your replacement is late",
        body="Your replacement has not arrived yet. We are sorry and are looking into it.",
    )
    return "late"
