"""S4. One fraud review per customer, one refund per (order, amount).

Fraud review: a standalone ``FraudReviewWorkflow`` with the deterministic id
``fraud-review:{customer_id}``. A child workflow does not fit. Starting a child
whose id is already running fails, child starts take no
``WorkflowIDConflictPolicy``, and a ticket cannot await the result of a
workflow it did not start. So each ticket calls an activity that does
update-with-start with ``USE_EXISTING``: the first caller starts the review,
later callers attach to it, and the update returns the verdict once it exists.
The review stays open for ``VERDICT_TTL`` so tickets opened later reuse it.

Refund dedupe: both tickets derive the payment provider's idempotency key from
``(order_id, amount_cents)`` instead of from their own workflow id. The provider
then collapses the two calls into one refund. That holds only within the
provider's 24-hour dedupe window. Temporal itself has no cross-workflow
"exactly once" for a side effect.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Literal

from temporalio import activity, workflow
from temporalio.client import Client, WithStartWorkflowOperation
from temporalio.common import WorkflowIDConflictPolicy

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import Ticket, llm
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import DEFAULT_RETRY, MODEL, SHORT, TASK_QUEUE
    from comparisons.temporal.s1_refund import (
        APPROVAL_TIMEOUT,
        AWAITING_APPROVAL,
        Decision,
        RefundOutcome,
        _email,
    )

FRAUD_REVIEW_THRESHOLD_CENTS = 200_00
VERDICT_TTL = timedelta(hours=24)

Verdict = Literal["low", "high"]


@activity.defn
async def review_customer(customer_id: str) -> Verdict:
    return await llm.fraud_review(customer_id)


@workflow.defn
class FraudReviewWorkflow:
    def __init__(self) -> None:
        self._verdict: Verdict | None = None

    @workflow.run
    async def run(self, customer_id: str) -> Verdict:
        self._verdict = await workflow.execute_activity(review_customer, customer_id, **MODEL)
        await workflow.sleep(VERDICT_TTL)
        # Let any update that arrived during the last task finish before the
        # run closes, otherwise its caller sees an error and retries.
        await workflow.wait_condition(workflow.all_handlers_finished)
        return self._verdict

    @workflow.update
    async def verdict(self) -> Verdict:
        await workflow.wait_condition(lambda: self._verdict is not None)
        assert self._verdict is not None
        return self._verdict


class FraudReviewActivities:
    """Needs a Client, so it is registered as an instance in worker.py."""

    def __init__(self, client: Client) -> None:
        self._client = client

    @activity.defn
    async def join_fraud_review(self, customer_id: str) -> Verdict:
        """Start the customer's review or attach to the running one, and wait
        for its verdict. The update id is the calling ticket's workflow id, so
        an activity retry re-attaches to the same update instead of adding a
        second one."""
        start = WithStartWorkflowOperation(
            FraudReviewWorkflow.run,
            customer_id,
            id=f"fraud-review:{customer_id}",
            task_queue=TASK_QUEUE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        return await self._client.execute_update_with_start_workflow(
            FraudReviewWorkflow.verdict,
            start_workflow_operation=start,
            id=f"verdict-for:{activity.info().workflow_id}",
        )


@workflow.defn
class SharedReviewRefundWorkflow:
    def __init__(self) -> None:
        self._stage = "loading"
        self._awaiting_approval = False
        self._decision: Decision | None = None

    @workflow.run
    async def run(self, ticket: Ticket) -> RefundOutcome:
        order = await workflow.execute_activity(acts.load_order, ticket.order_id, **SHORT)
        payment = await workflow.execute_activity(acts.load_payment_state, ticket.order_id, **SHORT)
        self._stage = "deciding"
        remedy = await workflow.execute_activity(acts.decide_remedy, args=[ticket, order, payment], **MODEL)

        outcome = RefundOutcome(remedy, refunded=False, reason="reply_only")
        if remedy.kind == "refund":
            approved = True
            if remedy.amount_cents > FRAUD_REVIEW_THRESHOLD_CENTS:
                self._stage = "fraud_review"
                verdict = await workflow.execute_activity(
                    FraudReviewActivities.join_fraud_review,
                    ticket.customer_id,
                    start_to_close_timeout=timedelta(minutes=10),
                    retry_policy=DEFAULT_RETRY,
                )
                approved = verdict == "low"

            limit = await workflow.execute_activity(acts.load_auto_limit_cents, **SHORT)
            if approved and remedy.amount_cents > limit:
                approved = await self._wait_for_approval()

            if approved:
                self._stage = "refunding"
                # Derived from the order and amount, not the workflow id, so a
                # second ticket deciding the same refund presents the same key.
                key = f"refund:{ticket.order_id}:{remedy.amount_cents}"
                await workflow.execute_activity(
                    acts.issue_refund, args=[ticket.order_id, remedy.amount_cents, key], **SHORT
                )
                outcome = RefundOutcome(remedy, refunded=True, reason="refunded")
            else:
                outcome = RefundOutcome(remedy, refunded=False, reason="declined")

        self._stage = "emailing"
        await workflow.execute_activity(
            acts.send_email, args=[ticket.customer_id, *_email(ticket, outcome)], **SHORT
        )
        self._stage = "done"
        return outcome

    async def _wait_for_approval(self) -> bool:
        self._stage = "awaiting_approval"
        self._awaiting_approval = True
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(True)])
        try:
            await workflow.wait_condition(lambda: self._decision is not None, timeout=APPROVAL_TIMEOUT)
        except asyncio.TimeoutError:
            pass
        self._awaiting_approval = False
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(False)])
        return self._decision is not None and self._decision.approved

    @workflow.update
    def decide(self, decision: Decision) -> None:
        self._decision = decision

    @decide.validator
    def _validate_decide(self, decision: Decision) -> None:
        if not self._awaiting_approval:
            raise ValueError("this case is not waiting for approval")

    @workflow.query
    def stage(self) -> str:
        return self._stage


ACTIVITIES = [review_customer]
