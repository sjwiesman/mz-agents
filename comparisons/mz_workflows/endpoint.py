"""One endpoint serving S1 to S7 and S9 to S11.

    uv run mz-workflows serve comparisons.mz_workflows.endpoint:ENDPOINT --runtime ws://127.0.0.1:8766

The runtime deploys from `ENDPOINT.manifest()`. Change `code_version` whenever
workflow behavior changes, then move cases with `Client.rollout`, as
`s8_rollout.py` shows.
"""

from __future__ import annotations

from comparisons.mz_workflows import (
    s1_refund,
    s2_chargeback,
    s3_delivery_wait,
    s4_shared_work,
    s5_agent_loop,
    s6_statement,
    s7_trip_saga,
    s9_recall_hold,
    s10_gold_perk,
    s11_dunning,
)
from mz_workflows import Endpoint

ENDPOINT = Endpoint(
    [
        s1_refund.wf,
        s2_chargeback.wf,
        s3_delivery_wait.wf,
        s4_shared_work.wf,
        s4_shared_work.fraud_review,
        s5_agent_loop.chat,
        s6_statement.wf,
        s7_trip_saga.wf,
        s9_recall_hold.wf,
        s10_gold_perk.wf,
        s11_dunning.wf,
    ],
    actions=[
        s1_refund.refund,
        s1_refund.reverse_refund,
        s1_refund.send_mail,
        s3_delivery_wait.reship,
        *s7_trip_saga.BOOK.values(),
        *(book.undo for book in s7_trip_saga.BOOK.values() if book.undo is not None),
        s9_recall_hold.hold,
        s9_recall_hold.release,
        s10_gold_perk.grant,
        s10_gold_perk.revoke,
        s11_dunning.suspend,
        s11_dunning.reinstate,
    ],
    observables=[
        s1_refund.choose_remedy,
        s4_shared_work.review_risk,
        s5_agent_loop.chat_turn,
        s5_agent_loop.track_shipment,
        s6_statement.list_page,
    ],
    views=[
        s1_refund.orders,
        s1_refund.payment_state,
        s1_refund.policy,
        s3_delivery_wait.shipments,
        s9_recall_hold.recalled_orders,
        s10_gold_perk.customers,
        s11_dunning.unpaid,
        s11_dunning.policy,
    ],
    code_version="comparisons-1",
)
