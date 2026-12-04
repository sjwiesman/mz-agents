"""S4. Tickets that share a fraud review and deduplicate refunds.

    body:  choose (step: model observable, fraud review child, approval)  ->  refund  ->  mail
                     |
                     +-- child: s4_fraud_review, keyed by customer

Both requirements come from identity rather than coordination code:

- A child case is named by (workflow, key). Every ticket of a customer that
  needs a review starts or joins the case keyed by that customer, and all of
  them wait on its one result. `retain=` lets the verdict expire 30 days after
  the review ends, so a ticket after that starts a fresh review.
- A maintained effect is named by (action, key fields, args), not by case.
  Two tickets that maintain a refund of the same amount for the same order
  declare the same effect, which the gate admits once under one idempotency
  key. Different amounts for one order are a conflict the gate holds for an
  operator. A committed effect is named by its case, so the refund is
  maintained until each ticket ends.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import Ticket, llm
from comparisons.mz_workflows.s1_refund import (
    Choice,
    ask_approval,
    choose_remedy,
    orders,
    payment_state,
    remedy_prompt,
    resolve,
)
from mz_workflows import ChildTimeoutError, Ctx, Workflow, observable

FRAUD_REVIEW_OVER_CENTS = 20_000


class FraudVerdict(BaseModel):
    risk: Literal["low", "high"]


@observable("llm.fraud_review", version="1")
async def review_risk(customer_id: str) -> FraudVerdict:
    """One model call over the customer's history."""
    return FraudVerdict(risk=await llm.fraud_review(customer_id))


fraud_review = Workflow("s4_fraud_review")


@fraud_review.run
async def assess(ctx: Ctx, customer_id: str) -> FraudVerdict:
    return ctx.end(await ctx.observe(review_risk, customer_id))  # Ending gives the parents the verdict.


wf = Workflow("s4_shared_work", children=[fraud_review])


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order, pay = ctx.rows(orders)[t.order_id], ctx.rows(payment_state, fields=("refunded_cents",))[t.order_id]
    remedy = await ctx.observe(choose_remedy, remedy_prompt(t, order, pay))
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    if remedy.amount_cents > FRAUD_REVIEW_OVER_CENTS:
        try:  # Parents pass equal input: the customer, which names the work.
            verdict = await ctx.child(
                fraud_review,
                t.customer_id,
                t.customer_id,
                output=FraudVerdict,
                timeout=timedelta(hours=1),
                retain=timedelta(days=30),
            )
        except ChildTimeoutError:
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
        if verdict.risk != "low":
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
    if not await ask_approval(ctx, t, remedy.amount_cents):
        return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    # Same order and amount as another ticket's refund: the same effect, so this
    # waits on (or immediately sees) that one refund.
    return await resolve(ctx, t, await ctx.step(choose, t))
