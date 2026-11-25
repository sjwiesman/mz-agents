"""S4. Shared fraud review and deduplicated refund. The processes are in
`s4_shared_review.bpmn`. Start a ticket with
`s1_refund.start_ticket(client, ticket, PROCESS_ID)`.

The Python here publishes the two messages the BPMN throws. In Zeebe a message
throw event is a job, so the worker decides the name, key, TTL and ID.
"""

from __future__ import annotations

from typing import Any

from camunda_orchestration_sdk import ConnectedJobContext, MessagePublicationRequest, MessagePublicationRequestVariables

from comparisons.camunda.jobs import job
from comparisons.common.services import llm

PROCESS_ID = "s4_ticket"
TTL_MS = 60 * 60 * 1000


@job("request-fraud-review")
async def request_fraud_review(job: ConnectedJobContext) -> None:
    """The customer is the correlation key, so a second ticket's request joins
    the running review. The ticket ID is the message ID, so a retried job
    publishes nothing new while the first message is buffered."""
    ticket = job.variables.to_dict()["ticket"]
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="fraud_review_requested",
            correlation_key=ticket["customer_id"],
            message_id=ticket["ticket_id"],
            time_to_live=TTL_MS,
            variables=MessagePublicationRequestVariables.from_dict(
                {"customer_id": ticket["customer_id"], "requester": ticket["ticket_id"]}
            ),
        )
    )


@job("fraud-review", timeout_ms=120_000)
async def fraud_review(job: ConnectedJobContext) -> dict[str, Any]:
    return {"fraud_verdict": await llm.fraud_review(job.variables.to_dict()["customer_id"])}


@job("publish-verdict")
async def publish_verdict(job: ConnectedJobContext) -> None:
    """Buffered for an hour: the ticket opens its subscription after it
    requests the review, and the verdict can come first."""
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="fraud_verdict",
            correlation_key=v["to_ticket"],
            message_id=f"verdict:{v['to_ticket']}",
            time_to_live=TTL_MS,
            variables=MessagePublicationRequestVariables.from_dict({"fraud_verdict": v["fraud_verdict"]}),
        )
    )
