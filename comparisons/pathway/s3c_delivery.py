"""S3 with change data capture: a survey on delivery, an apology after 7 days.

The reship is an async UDF, not a subscriber, because its result, the tracking
number, must flow back into the dataflow to join `shipments`. Its answer is
memoized for the row and cached on disk, and the carrier deduplicates by key.

The wait is a join. A case is due a survey when its shipment row says
`delivered`, and an apology when the clock passes its deadline first. Nothing
registers a wait, so a delivery that lands before the case starts is seen.
`deduplicate` with an acceptor that refuses every new value keeps the first
outcome per ticket, so a delivery after the apology, or a correction after the
survey, changes nothing.
"""

from __future__ import annotations

from datetime import timedelta

import pathway as pw

from comparisons.common.services import carrier, mail
from comparisons.pathway.app import Ledger, Sources, once

DELIVERY_DEADLINE = timedelta(days=7)

TEXT = {
    "survey": ("How did we do?", "Your replacement arrived. Tell us how we did."),
    "apology": ("Sorry for the delay", "Your replacement is late. We are on it."),
}


@pw.udf(
    executor=pw.udfs.async_executor(retry_strategy=pw.udfs.ExponentialBackoffRetryStrategy(max_retries=5)),
    cache_strategy=pw.udfs.DiskCache(),
)
async def reship(order_id: str, ticket_id: str) -> str:
    return await carrier.reship(order_id, f"reship-{ticket_id}")


def outcomes(src: Sources) -> pw.Table:
    cases = (
        src.reships.select(*pw.this, tracking_no=reship(pw.this.order_id, pw.this.ticket_id))
        .join_left(src.shipments, pw.left.tracking_no == pw.right.tracking_no, id=pw.left.id)
        .select(*pw.left, status=pw.right.status)
        .join(src.clock, id=pw.left.id)
        .select(*pw.left, now=pw.right.now)
    )
    due = cases.select(
        pw.this.ticket_id,
        pw.this.customer_id,
        outcome=pw.if_else(
            pw.this.status == "delivered",
            "survey",
            pw.if_else(pw.this.now >= pw.this.requested_at + DELIVERY_DEADLINE, "apology", ""),
        ),
    ).filter(pw.this.outcome != "")
    return due.deduplicate(value=pw.this.outcome, instance=pw.this.ticket_id, acceptor=lambda new, old: False)


def wire(src: Sources, ledger: Ledger) -> None:
    async def send(row: dict, key: str) -> None:
        subject, body = TEXT[row["outcome"]]
        await mail.send(row["customer_id"], subject, body)

    once(outcomes(src), ledger, "followup", lambda r: r["ticket_id"], send)
