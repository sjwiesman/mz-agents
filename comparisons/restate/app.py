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
from comparisons.restate.s2c_chargeback_kafka import (
    chargeback_refund as chargeback_refund_fed,
    chargeback_watch as chargeback_watch_fed,
    payment_feed,
)
from comparisons.restate.s3_delivery import delivery_followup
from comparisons.restate.s3c_delivery_kafka import delivery_followup as delivery_followup_fed, shipment_feed
from comparisons.restate.s4_shared import fraud_review, order_refunds, shared_refund
from comparisons.restate.s5_agent import conversation
from comparisons.restate.s6_statement import monthly_statement
from comparisons.restate.s7_trip_saga import trip_booking
from comparisons.restate.s11_dunning import dunning, invoice_feed, invoice_payment_feed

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
        payment_feed,
        chargeback_watch_fed,
        chargeback_refund_fed,
        shipment_feed,
        delivery_followup_fed,
        dunning,
        invoice_feed,
        invoice_payment_feed,
    ]
)

if __name__ == "__main__":
    asyncio.run(restate.serve(app))
