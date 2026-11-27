"""Worker for every scenario. Run with ``python -m comparisons.temporal.worker``.

Prerequisites on the namespace, done once by an operator:

    temporal operator search-attribute create --name AwaitingApproval --type Bool
"""

from __future__ import annotations

import asyncio

from temporalio.client import Client
from temporalio.worker import Worker

from comparisons.temporal import (
    activities as shared,
    cdc_bridge,
    s2_chargeback,
    s2c_chargeback_signal,
    s3_delivery_wait,
    s4_shared_review,
    s5_agent_loop,
    s6_statement,
    s7_trip_saga,
    s9_recall_hold,
    s10_gold_perk,
    s11_dunning,
)
from comparisons.temporal.s1_refund import RefundWorkflow
from comparisons.temporal.s2_chargeback import ChargebackAwareRefundWorkflow
from comparisons.temporal.s3_delivery_wait import ReshipWorkflow
from comparisons.temporal.s3c_delivery_signal import ReshipSignalWorkflow
from comparisons.temporal.s4_shared_review import (
    FraudReviewActivities,
    FraudReviewWorkflow,
    SharedReviewRefundWorkflow,
)
from comparisons.temporal.s5_agent_loop import ConversationWorkflow
from comparisons.temporal.s6_statement import StatementWorkflow
from comparisons.temporal.s7_trip_saga import TripSagaWorkflow

WORKFLOWS = [
    RefundWorkflow,
    ChargebackAwareRefundWorkflow,
    ReshipWorkflow,
    FraudReviewWorkflow,
    SharedReviewRefundWorkflow,
    ConversationWorkflow,
    StatementWorkflow,
    TripSagaWorkflow,
    cdc_bridge.RowWatch,
    s2c_chargeback_signal.ChargebackSignalRefundWorkflow,
    ReshipSignalWorkflow,
    s9_recall_hold.RecallHoldWorkflow,
    s10_gold_perk.GoldPerkWorkflow,
    s11_dunning.DunningWorkflow,
]


def build_worker(client: Client) -> Worker:
    activities = [
        *shared.ALL,
        *s2_chargeback.ACTIVITIES,
        *s3_delivery_wait.ACTIVITIES,
        *s4_shared_review.ACTIVITIES,
        FraudReviewActivities(client).join_fraud_review,
        *s5_agent_loop.ACTIVITIES,
        *s6_statement.ACTIVITIES,
        *s7_trip_saga.ACTIVITIES,
        *s2c_chargeback_signal.ACTIVITIES,
        *s9_recall_hold.ACTIVITIES,
        *s10_gold_perk.ACTIVITIES,
        *s11_dunning.ACTIVITIES,
        cdc_bridge.Subscriptions(client).subscribe,
    ]
    return Worker(client, task_queue=shared.TASK_QUEUE, workflows=WORKFLOWS, activities=activities)


async def main(target: str = "localhost:7233", namespace: str = "default") -> None:
    client = await Client.connect(target, namespace=namespace)
    await build_worker(client).run()


if __name__ == "__main__":
    asyncio.run(main())
