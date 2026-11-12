"""S3 on Inngest, with database changes as events.

`wait_for_event` matches only events sent after the wait starts
(https://www.inngest.com/docs/features/inngest-functions/steps-workflows/wait-for-event),
so the function reads the status before it waits. A delivery between that
read and the start of the wait is seen by neither, so the function reads the
status again when the wait times out.
"""

from __future__ import annotations

from datetime import timedelta

import inngest
from comparisons.common.services import carrier, db, mail
from comparisons.inngest.app import client

DELIVERY_WINDOW = timedelta(days=7)


async def delivered(tracking_no: str) -> bool:
    return await db.shipment_status(tracking_no) == "delivered"


@client.create_function(fn_id="s3c-reship", trigger=inngest.TriggerEvent(event="support/reship.requested"))
async def reship_and_follow_up(ctx: inngest.Context) -> str:
    req, step = ctx.event.data, ctx.step
    tracking_no = await step.run("reship", carrier.reship, req["order_id"], f"reship:{req['ticket_id']}")
    arrived = await step.run("check", delivered, tracking_no)
    if not arrived:
        event = await step.wait_for_event(
            "delivered",
            event="db/shipments.updated",
            if_exp=f"async.data.new.tracking_no == '{tracking_no}' && async.data.new.status == 'delivered'",
            timeout=DELIVERY_WINDOW,
        )
        arrived = event is not None or await step.run("check-again", delivered, tracking_no)
    if arrived:
        await step.run("mail", mail.send, req["customer_id"], "How did we do?", "Your replacement arrived.")
        return "delivered"
    await step.run("mail", mail.send, req["customer_id"], "Sorry for the delay", "Your replacement is late.")
    return "late"


FUNCTIONS = [reship_and_follow_up]
