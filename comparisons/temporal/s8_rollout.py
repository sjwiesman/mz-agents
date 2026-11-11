"""S8. The refund rule changes while 1,000 cases wait on an approval.

Version 2 of S1's ``RefundWorkflow``: the auto-approve limit doubles for gold
customers. It replaces the S1 class in the worker under the same workflow type,
so a rolling restart of the workers moves every open case onto it.

Two mechanisms, because a waiting case has already passed the limit check:

- ``workflow.patched("gold-tier-limit")`` gates the new rule where S1 decides.
  New cases take it. A waiting case replays to the old branch, because its
  history has no marker there, and replay stays deterministic.
- The ``tier_rule_changed`` signal wakes waiting cases so they check the new
  rule once. The operator sends it to every waiting case after every worker
  runs this code:

    temporal workflow signal --name tier_rule_changed \\
        --query 'WorkflowType="RefundWorkflow" AND ExecutionStatus="Running" AND AwaitingApproval=true' \\
        --reason "gold tier limit" --yes

A gold case now under its limit stops waiting, its request leaves the reviewer
query, and it refunds. Any other case waits again until the deadline its first
wait fixed. The model is not asked again: replay reads its answer from history.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import activity, workflow

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import Ticket, db
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import MODEL, SHORT
    from comparisons.temporal.s1_refund import (
        APPROVAL_TIMEOUT,
        AWAITING_APPROVAL,
        Decision,
        RefundOutcome,
        _email,
    )

GOLD_FACTOR = 2


@activity.defn
async def load_customer_tier(customer_id: str) -> str:
    return await db.customer_tier(customer_id) or "standard"


ACTIVITIES = [load_customer_tier]


@workflow.defn(name="RefundWorkflow")
class RefundWorkflowV2:
    def __init__(self) -> None:
        self._stage = "loading"
        self._awaiting_approval = False
        self._decision: Decision | None = None
        self._recheck = False

    @workflow.run
    async def run(self, ticket: Ticket) -> RefundOutcome:
        order = await workflow.execute_activity(acts.load_order, ticket.order_id, **SHORT)
        payment = await workflow.execute_activity(acts.load_payment_state, ticket.order_id, **SHORT)

        self._stage = "deciding"
        remedy = await workflow.execute_activity(acts.decide_remedy, args=[ticket, order, payment], **MODEL)

        if remedy.kind == "reply_only":
            outcome = RefundOutcome(remedy, refunded=False, reason="reply_only")
        else:
            base = limit = await workflow.execute_activity(acts.load_auto_limit_cents, **SHORT)
            # S1's own patch stays. The tier rule is a second one.
            if workflow.patched("limit-counts-prior-refunds"):
                amount = remedy.amount_cents + payment.refunded_cents
            else:
                amount = remedy.amount_cents
            if workflow.patched("gold-tier-limit"):
                limit = await self._tier_limit(ticket, limit)
            needs_approval = amount > limit

            approved = True
            if needs_approval:
                approved = await self._wait_for_approval(ticket, amount, base)

            if approved:
                self._stage = "refunding"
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

    async def _tier_limit(self, ticket: Ticket, limit: int) -> int:
        tier = await workflow.execute_activity(load_customer_tier, ticket.customer_id, **SHORT)
        return limit * GOLD_FACTOR if tier == "gold" else limit

    async def _wait_for_approval(self, ticket: Ticket, amount: int, base: int) -> bool:
        self._stage = "awaiting_approval"
        self._awaiting_approval = True
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(True)])
        # The first wait is S1's: one timer of the full timeout, so a waiting
        # case replays it unchanged. A recheck waits again only for what is left.
        deadline = workflow.now() + APPROVAL_TIMEOUT
        approved = False
        while (left := deadline - workflow.now()) > timedelta(0):
            try:
                await workflow.wait_condition(lambda: self._decision is not None or self._recheck, timeout=left)
            except asyncio.TimeoutError:
                break
            if self._decision is not None:
                approved = self._decision.approved
                break
            # Only a signal sent to this code reaches here, so no patch is needed.
            self._recheck = False
            if amount <= await self._tier_limit(ticket, base):
                approved = True
                break
        self._awaiting_approval = False
        workflow.upsert_search_attributes([AWAITING_APPROVAL.value_set(False)])
        return approved

    @workflow.signal
    def tier_rule_changed(self) -> None:
        self._recheck = True

    @workflow.update
    def decide(self, decision: Decision) -> str:
        self._decision = decision
        return self._stage

    @decide.validator
    def _validate_decide(self, decision: Decision) -> None:
        if not self._awaiting_approval:
            raise ValueError("this case is not waiting for approval")

    @workflow.query
    def stage(self) -> str:
        return self._stage

