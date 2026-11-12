"""S3 with change data capture allowed: Restate's Kafka ingress.

A Debezium topic of `shipments`, keyed by tracking number, is subscribed to
`ShipmentFeed/changed` (https://docs.restate.dev/services/invocation/kafka).
The feed object holds the latest status and the awakeables of the workflows
waiting for delivery. Its handlers run one at a time per tracking number, so a
workflow that registers after the delivery is resolved at once.

    curl localhost:9070/subscriptions --json '{"source": "kafka://cdc/pg.public.shipments",
        "sink": "service://ShipmentFeed/changed"}'
"""

from __future__ import annotations

from datetime import timedelta

import restate
from restate import ObjectContext, WorkflowContext

from comparisons.common.services import carrier, mail
from comparisons.restate.s3_delivery import ReshipRequest

DELIVERY_WINDOW = timedelta(days=7)

shipment_feed = restate.VirtualObject("ShipmentFeed")


@shipment_feed.handler()
async def changed(ctx: ObjectContext, event: dict) -> None:
    status = event["after"]["status"]
    ctx.set("status", status)
    if status == "delivered":
        for awakeable_id in await ctx.get("waiting", type_hint=list[str]) or []:
            ctx.resolve_awakeable(awakeable_id, True)
        ctx.clear("waiting")


@shipment_feed.handler()
async def await_delivery(ctx: ObjectContext, awakeable_id: str) -> None:
    if await ctx.get("status", type_hint=str) == "delivered":
        ctx.resolve_awakeable(awakeable_id, True)
    else:
        ctx.set("waiting", [*(await ctx.get("waiting", type_hint=list[str]) or []), awakeable_id])


delivery_followup = restate.Workflow("DeliveryFollowupFed")


@delivery_followup.main()
async def run(ctx: WorkflowContext, req: ReshipRequest) -> str:
    tracking_no = await ctx.run_typed(
        "reship", carrier.reship, order_id=req.order_id, idempotency_key=f"reship:{req.ticket_id}"
    )
    awakeable_id, delivered = ctx.awakeable(type_hint=bool)
    ctx.object_send(await_delivery, key=tracking_no, arg=awakeable_id)
    match await restate.select(delivered=delivered, deadline=ctx.sleep(DELIVERY_WINDOW)):
        case ["delivered", _]:
            subject, body = "How did we do?", "Your replacement arrived. Tell us how we handled your request."
        case _:
            subject, body = "Your replacement is late", "Your replacement has not arrived yet. We are sorry."
    await ctx.run_typed("email", mail.send, to_customer_id=req.customer_id, subject=subject, body=body)
    return "delivered" if subject == "How did we do?" else "late"
