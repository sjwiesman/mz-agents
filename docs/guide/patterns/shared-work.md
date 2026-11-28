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

from mz_agents.sdk import ChildTimeoutError, Ctx, EffectFailedError, Endpoint, Workflow, observable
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


@observable("llm.assess_risk", version="opus-5-5.1")
async def assess_risk(customer_id: str) -> FraudVerdict:
    return await llm.parse(f"Assess refund fraud risk for customer {customer_id}. Answer low or high.", FraudVerdict)


fraud_review = Workflow("fraud_review")  # Cases come only from parents.


@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    return ctx.end(await ctx.observe(assess_risk, inp.customer_id))  # Ending delivers the verdict.


wf = Workflow("refund_ticket", cases=tickets, grace=timedelta(0), children=[fraud_review])


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.rows(orders)[t.order_id]
    remedy = await ctx.observe(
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
        ctx.commit(send_mail, outcome_mail(ctx.key, t, choice.kind))
        return ctx.end(choice.kind)
    try:
        # Same order and amount as another ticket's refund: the same effect.
        await ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectFailedError:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return ctx.end("refund_failed")
    ctx.commit(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))  # The refund stays.
    return ctx.end("refunded")


ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reverse_refund, send_mail],
    observables=[decide, assess_risk],
    views=[tickets, orders, payments],
    code_version="refunds-1",
)
```

Two identities do the work:

- **A child is named by (workflow, case ID).** Every ticket that awaits `ctx.child(fraud_review, customer_id, ...)` starts or joins the one case keyed by that customer and waits on its one result, which the review delivers when it returns `ctx.end(verdict)`. Every parent must pass equal input, or awaiting raises `ChildInputMismatchError`. With `retain=`, the result expires 30 days after the review ends, and the next ticket to ask starts a fresh review. See [Parents and children](../concepts/parents-and-children.md).
- **A maintained effect is named by its action, business key, arguments and issue, not by its case.** Two tickets that maintain `Refund(order_id="o-1", amount_cents=4000)` declare the same effect. The gate admits it once, under one idempotency key, and both tickets await the same outcome. Each ticket then commits the refund for that ticket and returns `ctx.end(...)`. See [Effects](../concepts/effects.md).
- **A committed effect is once for its obligation.** `ctx.commit` declares one effect for each (action, business key) in the scope `once_per` names: the row by default, so two tickets that commit the same refund declare two effects. `once_per="key"` makes it one for every case that commits that key. That is why the refund is maintained until the ticket ends, and only the mail, which is per ticket anyway, is committed. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **Business keys are enforced among live cases.** The business key is the tuple of argument fields named in `key=`, here `order_id`, and the gate allows one effect per business key at a time among live cases. An effect of a case that ended and stays, committed or ended with `ctx.end`, releases its claim, so a later ticket about the same order can refund it again.

The mail is keyed by `(ref, purpose)`, with the ticket as `ref`, so each ticket gets its own message. Key a mail by the order instead and the customer gets one mail per order, whichever ticket sends it.

## When the data changes

| Situation | What happens |
|---|---|
| Two tickets choose the same refund amount for one order | One effect. The provider is called once, and both tickets see the same receipt. |
| Two tickets choose different amounts for one order | Two versions of one business key. Under the default `on_conflict="hold"`, neither is sent until an operator picks one with `Client.resolve_conflict`. With `on_conflict="first"` on the action, the version whose settle window ends first is sent, and awaiting the other raises `EffectSupersededError`. |
| A second ticket needs a review while the first ticket's review runs | It joins the running review and waits on its result. |
| A ticket needs a review within 30 days after one ended | It reads the retained result. No model is asked. |
| A ticket needs a review more than 30 days after one ended | The result has expired. A fresh review runs. |
| One ticket stops wanting the refund while another still wants it | Nothing is withdrawn or undone. An effect is owned by every case that declares it, and the engine undoes it only when no live case maintains it. |
| A ticket is stopped with `Client.stop` before it ends | It stops owning what it maintained. The refund stays, because the other ticket still maintains it. |
| A ticket for the same order arrives after the first ticket ended | The first refund was committed when its ticket ended and released the `order_id` claim. A refund of the same amount is the same effect, already confirmed, so nothing is sent. A refund of a different amount is a new effect, sent once its settle window passes. |

## Pitfalls

- **End the ticket before its row leaves.** The cases view is `tickets`, open tickets. A ticket closed while its refund is only maintained ends the case, and the engine undoes the refund unless another ticket still maintains it. The body commits the refund as soon as it confirms, and returns `ctx.end(...)`.
- **Content is identity.** Two effects differ if any argument differs, including a field you did not mean to vary, such as a timestamp or a free-text note. Keep effect arguments to what the target needs, and put the rest in the business object you key on.
- **A business key is a lock, not a merge.** Different arguments under one business key are a conflict, held for an operator by default. Choose `on_conflict="first"` only when any version is acceptable. See [Effects](../concepts/effects.md).
- **A failed effect keeps its business key.** If the shared refund fails, no other version of a refund for that order runs, whichever ticket declares it, until a case passes the error as `reissue=`, or an operator hands the key to another version with `Client.resolve_conflict`. The engine does not yet free the key for either. See [Not yet in the engine](../operations/architecture.md#not-yet-in-the-engine).
- **Children are shared, approvals are not.** Each ticket over the auto limit opens its own approval request, even for the same refund. Put a shared approval in a child keyed by the order if one answer should cover every ticket.
- **Dropping an ended child undoes nothing.** A review that returned `ctx.end` stands on its own and keeps its result and its committed effects, whatever its parents decide later.

## See also

- [Effects](../concepts/effects.md), [Parents and children](../concepts/parents-and-children.md), [Ownership](../concepts/ownership.md)
- [Operations](../operations/index.md) for resolving conflicts
- [Reference](../reference/index.md) for `ctx.child`, `@action(key=, on_conflict=)` and `Client.resolve_conflict`
