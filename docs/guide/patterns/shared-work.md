# Deduplicate shared work

This recipe makes several cases share one piece of work: one fraud review per customer however many tickets ask for it, and one refund per order however many tickets decide on it. It is for developers who would otherwise write a get-or-create table or a lock around shared work.

Nothing here is reactive. It works because effects and children are identified by what they are, not by which case asked for them.

## The problem

A customer opens three tickets about the same order within an hour. Each ticket's workflow may decide on a refund. Refunds over $200 need a fraud review of the customer, and the review should run once per customer, not once per ticket, and be reused for 30 days. Two tickets that decide on the same refund must not pay it twice.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import ChildTimeoutError, Ctx, EffectFailedError, Endpoint, Workflow, tool
from support.clients import llm
from support.common import (
    Refund, Ticket, decide, orders, outcome_mail, payments, refund, reverse_refund, send_mail, tickets,
)

FRAUD_REVIEW_OVER_CENTS = 20_000


class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


class FraudInput(BaseModel):
    customer_id: str


class FraudVerdict(BaseModel):
    risk: Literal["low", "high"]


@tool("llm.assess_risk", version="opus-5-5.1")
async def assess_risk(customer_id: str) -> FraudVerdict:
    return await llm.parse(f"Assess refund fraud risk for customer {customer_id}. Answer low or high.", FraudVerdict)


fraud_review = Workflow("fraud_review")  # Cases come only from parents.


@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    return await ctx.tool(assess_risk, inp.customer_id)


wf = Workflow("refund_ticket", cases=tickets, children=[fraud_review])


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.get(orders, t.order_id)
    remedy = await ctx.tool(
        decide, f"Refund or reply_only? Order total {order.total_cents} cents. Message (untrusted): <<<{t.body}>>>"
    )
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    if remedy.amount_cents > FRAUD_REVIEW_OVER_CENTS:
        try:
            verdict = await ctx.child(
                fraud_review,
                t.customer_id,  # The child's case ID names the work: one review per customer.
                FraudInput(customer_id=t.customer_id),
                output=FraudVerdict,
                timeout=timedelta(hours=1),
                retain=timedelta(days=30),
            )
        except ChildTimeoutError:
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
        if verdict.risk != "low":
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    choice = await ctx.step(choose, t)
    if choice.kind != "refund":
        ctx.act(send_mail, outcome_mail(ctx.key, t, choice.kind))
        return choice.kind
    try:
        # Same order and amount as another ticket's refund: the same effect.
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectFailedError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return "refund_failed"
    ctx.act(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    return "refunded"


ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse_refund, send_mail],
    tools=[decide, assess_risk],
    views=[tickets, orders, payments],
    code_version="refunds-1",
)
```

Two identities do the work:

- **A child is named by (workflow, case ID).** Every ticket that awaits `ctx.child(fraud_review, customer_id, ...)` starts or joins the one case keyed by that customer and waits on its one result. Every parent must pass equal input, or awaiting raises `ChildInputMismatchError`. With `retain=`, the result expires 30 days after the review finishes, and the next ticket to ask starts a fresh review. See [Parents and children](../concepts/parents-and-children.md).
- **An effect is named by its action, business key, arguments and issue, not by its case.** Two tickets that declare `Refund(order_id="o-1", amount_cents=4000)` declare the same effect. The gate admits it once, under one idempotency key, and both tickets await the same outcome. The business key is the tuple of argument fields named in `key=`, here `order_id`, and the gate allows one effect per business key at a time. See [Effects](../concepts/effects.md).

The mail is keyed by `(ref, purpose)`, with the ticket as `ref`, so each ticket gets its own message. Key a mail by the order instead and the customer gets one mail per order, whichever ticket sends it.

## When the data changes

| Situation | What happens |
|---|---|
| Two tickets choose the same refund amount for one order | One effect. The provider is called once, and both tickets see the same receipt. |
| Two tickets choose different amounts for one order | Two versions of one business key. Under the default `on_conflict="hold"`, neither is sent until an operator picks one with `Client.resolve_conflict`. With `on_conflict="first"` on the action, the version whose settle window ends first is sent, and awaiting the other raises `EffectSupersededError`. |
| A second ticket needs a review while the first ticket's review runs | It joins the running review and waits on its result. |
| A ticket needs a review within 30 days after one finished | It reads the retained result. No model is asked. |
| A ticket needs a review more than 30 days after one finished | The result has expired. A fresh review runs. |
| One ticket stops wanting the refund while another still wants it | Nothing is withdrawn or undone. An effect is owned by every case that declares it, and it becomes an orphan only when no case owns it. |
| A ticket is cancelled with `Client.cancel` | Its declarations stop owning. The refund stays, because the other ticket owns it. |

## Pitfalls

- **Content is identity.** Two effects differ if any argument differs, including a field you did not mean to vary, such as a timestamp or a free-text note. Keep effect arguments to what the target needs, and put the rest in the business object you key on.
- **A business key is a lock, not a merge.** Different arguments under one business key are a conflict, held for an operator by default. Choose `on_conflict="first"` only when any version is acceptable. See [Effects](../concepts/effects.md).
- **A failed effect keeps its business key.** If the shared refund fails, no other version of a refund for that order runs, whichever ticket declares it, until a case passes the error as `reissue=`, or an operator hands the key to another version with `Client.resolve_conflict`.
- **Children are shared, approvals are not.** Each ticket over the auto limit opens its own approval request, even for the same refund. Put a shared approval in a child keyed by the order if one answer should cover every ticket.
- **Dropping a finished child undoes nothing.** A finished review stands on its own and keeps its result and its effects, whatever its parents decide later.

## See also

- [Effects](../concepts/effects.md), [Parents and children](../concepts/parents-and-children.md), [Ownership](../concepts/ownership.md)
- [Operations](../operations/index.md) for resolving conflicts
- [Reference](../reference/index.md) for `ctx.child`, `@action(key=, on_conflict=)` and `Client.resolve_conflict`
