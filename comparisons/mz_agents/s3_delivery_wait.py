"""S3. Reship, then wait for delivery or seven days.

    ship  ->  follow_up

`follow_up` reads the shipment's status from `support.shipments`, a relation
the carrier integration's table reaches by CDC, and sleeps seven days. The
pending run wakes when either the row it read changes or the timer fires.
Nothing polls and nothing in the endpoint holds the wait.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import carrier
from comparisons.mz_agents.s1_refund import Email, send_mail
from mz_agents.sdk import Ctx, Idempotent, Retry, Workflow, action

DELIVERY_DEADLINE = timedelta(days=7)

wf = Workflow("s3_delivery_wait")
shipments = wf.view("support.shipments", key="tracking_no", columns=("status",))


class ReshipCase(BaseModel):
    ticket_id: str
    order_id: str
    customer_id: str


class Reship(BaseModel):
    order_id: str


class Shipped(BaseModel):
    ticket_id: str
    customer_id: str
    tracking_no: str


class ShipmentRow(BaseModel):
    status: Literal["in_transit", "delivered", "lost"]


@action("carrier.reship", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)))
async def reship(args: Reship, idempotency_key: str) -> str:
    return await carrier.reship(args.order_id, idempotency_key)


@wf.step
async def ship(ctx: Ctx, c: ReshipCase) -> Shipped:
    # The reship's result is its tracking number. A failed or unknown reship fails
    # the run, for an operator.
    tracking_no = await ctx.act(reship, Reship(order_id=c.order_id))
    return Shipped(ticket_id=c.ticket_id, customer_id=c.customer_id, tracking_no=tracking_no)


@wf.step(after=ship)
async def follow_up(ctx: Ctx, s: Shipped) -> str:
    row = ctx.read(shipments, s.tracking_no, into=ShipmentRow)
    if row is not None and row.status == "delivered":
        purpose, subject, body = "survey", "How did we do?", "Your replacement arrived. Tell us how we did."
    else:
        # Suspends until the deadline. A change to the row read above re-runs the
        # step first. The deadline is fixed on the first run and re-runs keep it.
        await ctx.sleep(DELIVERY_DEADLINE, name="delivery-deadline")
        purpose, subject, body = "apology", "Sorry for the delay", "Your replacement is late. We are on it."
    ctx.act(send_mail, Email(ref=s.ticket_id, purpose=purpose, customer_id=s.customer_id, subject=subject,
                             body=body))
    ctx.finish()
    return purpose
