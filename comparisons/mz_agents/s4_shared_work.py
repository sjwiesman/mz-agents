"""S4. Tickets that share a fraud review and deduplicate refunds.

    decide  ->  notify
       |
       +-- child: s4_fraud_review, keyed by customer

Both requirements come from identity rather than coordination code:

- A child case is named by (workflow, key). Every ticket of a customer that
  needs a review starts or joins the case keyed by that customer, and all of
  them wait on its one result.
- An effect is named by (action, key fields, args), not by case. Two tickets
  that declare a refund of the same amount for the same order declare the same
  effect, which the gate admits once under one idempotency key. Different
  amounts for one order are a conflict the gate holds for an operator.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import Remedy, Ticket
from comparisons.mz_agents.s1_refund import (
    Chargeback,
    OrderRow,
    Outcome,
    Policy,
    Refund,
    need,
    outcome_mail,
    refund,
    remedy_prompt,
    send_mail,
)
from mz_agents.sdk import Ctx, EffectFailedError, Workflow

FRAUD_REVIEW_OVER_CENTS = 20_000

fraud_review = Workflow("s4_fraud_review")
wf = Workflow("s4_shared_work", children=[fraud_review])
orders = wf.view("support.orders", key="order_id", columns=("customer_id", "total_cents"))
payment_state = wf.view("payments.payment_state", key="order_id", columns=("refunded_cents", "open_chargeback"))
policy = wf.view("support.refund_policy", key=None, columns=("auto_limit_cents",))


class FraudInput(BaseModel):
    customer_id: str


class FraudVerdict(BaseModel):
    risk: Literal["low", "high"]


@fraud_review.step
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    verdict = await ctx.model(f"Assess refund fraud risk for customer {inp.customer_id}. Answer low or high.",
                              output=FraudVerdict)
    ctx.finish()  # The result every waiting ticket receives.
    return verdict


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    pay = need(ctx.read(payment_state, t.order_id, into=Chargeback), f"payment state of {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order, pay.open_chargeback), output=Remedy)

    def out(kind: str, amount: int = 0) -> Outcome:
        return Outcome(ticket_id=t.ticket_id, customer_id=t.customer_id, kind=kind, amount_cents=amount)

    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    if remedy.amount_cents > FRAUD_REVIEW_OVER_CENTS:
        # Parents must pass equal input, so the input holds only what names the work.
        # No timeout: a child that never finishes keeps every ticket waiting.
        verdict = await ctx.child(fraud_review, t.customer_id, FraudInput(customer_id=t.customer_id),
                                  output=FraudVerdict)
        if verdict.risk != "low":
            return out("declined", remedy.amount_cents)
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={"ticket": t.body, "order_id": t.order_id,
                                                      "amount_cents": remedy.amount_cents},
                                      material=("order_id", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    # Same order and amount as another ticket's refund: the same effect, so this
    # waits on (or immediately sees) that one refund.
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    return out("refunded", remedy.amount_cents)


@wf.step(after=decide)
async def notify(ctx: Ctx, o: Outcome) -> Outcome:
    ctx.act(send_mail, outcome_mail(o))
    ctx.finish()
    return o
