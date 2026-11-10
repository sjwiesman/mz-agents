"""Worker for every scenario. Run with ``python -m comparisons.temporal.worker``.

Prerequisites on the namespace, done once by an operator:

    temporal operator search-attribute create --name AwaitingApproval --type Bool
"""

from __future__ import annotations

import asyncio

from temporalio.client import Client
from temporalio.worker import Worker

from comparisons.temporal import activities as shared
from comparisons.temporal import (
    s2_chargeback,
    s3_delivery_wait,
    s4_shared_review,
    s5_agent_loop,
    s6_statement,
    s7_trip_saga,
)
from comparisons.temporal.s1_refund import RefundWorkflow
from comparisons.temporal.s2_chargeback import ChargebackAwareRefundWorkflow
from comparisons.temporal.s3_delivery_wait import ReshipWorkflow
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
    ]
    return Worker(client, task_queue=shared.TASK_QUEUE, workflows=WORKFLOWS, activities=activities)


async def main(target: str = "localhost:7233", namespace: str = "default") -> None:
    client = await Client.connect(target, namespace=namespace)
    await build_worker(client).run()


if __name__ == "__main__":
    asyncio.run(main())
