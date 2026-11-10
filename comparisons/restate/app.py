"""One deployment serving every scenario.

Run it with `python -m comparisons.restate.app`, then register it once with
`restate deployments register http://localhost:9080`. Each registration is an
immutable deployment: in-flight invocations stay on the deployment they
started on, and new invocations go to the newest one.
"""

from __future__ import annotations

import asyncio

import restate

from comparisons.restate.s1_refund import refund_workflow, review_inbox
from comparisons.restate.s2_chargeback import chargeback_refund, chargeback_watch
from comparisons.restate.s3_delivery import delivery_followup
from comparisons.restate.s4_shared import fraud_review, order_refunds, shared_refund
from comparisons.restate.s5_agent import conversation
from comparisons.restate.s6_statement import monthly_statement
from comparisons.restate.s7_trip_saga import trip_booking

app = restate.app(
    [
        refund_workflow,
        review_inbox,
        chargeback_refund,
        chargeback_watch,
        delivery_followup,
        shared_refund,
        fraud_review,
        order_refunds,
        conversation,
        monthly_statement,
        trip_booking,
    ]
)

if __name__ == "__main__":
    asyncio.run(restate.serve(app))
