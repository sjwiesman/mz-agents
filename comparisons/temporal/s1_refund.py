"""S1. Refund with approval.

Start one workflow per ticket with id ``ticket:{ticket_id}``. The reviewer's
application finds pending cases with the visibility query
``AwaitingApproval = true`` and answers through the ``decide`` update.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import SearchAttributeKey

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import Remedy, Ticket
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import MODEL, SHORT

APPROVAL_TIMEOUT = timedelta(hours=4)

# Custom search attribute. It must be registered on the namespace once
# (temporal operator search-attribute create --name AwaitingApproval --type Bool).
AWAITING_APPROVAL = SearchAttributeKey.for_bool("AwaitingApproval")


@dataclass
class Decision:
    approved: bool
    reviewer: str


@dataclass
class RefundOutcome:
    remedy: Remedy
    refunded: bool
    reason: str


@workflow.defn
class RefundWorkflow:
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

        if remedy.kind == "reply_only":
            outcome = RefundOutcome(remedy, refunded=False, reason="reply_only")
        else:
            limit = await workflow.execute_activity(acts.load_auto_limit_cents, **SHORT)
            # A change to this rule must be gated by workflow.patched. Cases
            # already waiting for approval replay through this line, and a
            # different answer would make them schedule a refund where history
            # says they started a timer, which fails replay with a
            # nondeterminism error.
            if workflow.patched("limit-counts-prior-refunds"):
                needs_approval = remedy.amount_cents + payment.refunded_cents > limit
            else:
                needs_approval = remedy.amount_cents > limit

            approved = True
            if needs_approval:
                approved = await self._wait_for_approval()

            if approved:
                self._stage = "refunding"
                # The workflow id is unique per ticket and stable across
                # retries and worker restarts, so the provider sees one key.
                key = f"refund:{workflow.info().workflow_id}"
                await workflow.execute_activity(
                    acts.issue_refund, args=[ticket.order_id, remedy.amount_cents, key], **SHORT
                )
                outcome = RefundOutcome(remedy, refunded=True, reason="approved" if needs_approval else "auto")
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
    def decide(self, decision: Decision) -> str:
        self._decision = decision
        return self._stage

    @decide.validator
    def _validate_decide(self, decision: Decision) -> None:
        # Rejected updates are not written to history, and the reviewer gets
        # an error back instead of a silently ignored click.
        if not self._awaiting_approval:
            raise ValueError("this case is not waiting for approval")

    @workflow.query
    def stage(self) -> str:
        return self._stage


def _email(ticket: Ticket, outcome: RefundOutcome) -> tuple[str, str]:
    if outcome.refunded:
        return (
            f"Your refund for order {ticket.order_id}",
            f"We refunded {outcome.remedy.amount_cents / 100:.2f}.",
        )
    if outcome.reason == "declined":
        return (f"About order {ticket.order_id}", "We could not approve a refund for this order.")
    return (f"About order {ticket.order_id}", "Thanks for reaching out. Here is what we found.")
