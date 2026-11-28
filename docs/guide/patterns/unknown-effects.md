# Report an unknown effect

This recipe handles a refund whose outcome the engine cannot determine: it tells the customer at once that the refund is being checked, then waits for an operator's finding and acts on it. It is for developers whose workflows must keep a customer informed while a person reconciles a write that may or may not have happened.

## The problem

An effect is `unknown` when the engine cannot tell whether it happened and cannot safely try again. For a refund this happens when the provider's response is lost and the idempotency window has closed, or when every attempt inside the window was answered with an exception the action body did not classify. Paying twice is worse than paying late, so the engine never resends an `unknown` effect. A person looks at the provider and finds out.

Awaiting an `unknown` effect raises `EffectUnknownError`. This workflow wants the customer to hear "we are confirming your refund" at once, and the final outcome once an operator has checked the provider.

## The code

```python
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailedError, EffectUnknownError, Endpoint, Workflow, view
from support.common import (
    Refund, Ticket, decide, orders, outcome_mail, payments, policy, refund, reverse_refund, send_mail, tickets,
)


class Choice(BaseModel):
    kind: Literal["refund", "reply_only"]
    amount_cents: int = 0


class Finding(BaseModel):
    refunded: bool  # What the operator found at the provider.


findings = view("ops.refund_findings", key="order_id", row=Finding)  # Written by operators.

wf = Workflow("refund_ticket", cases=tickets, grace=timedelta(0))


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.rows(orders)[t.order_id]
    remedy = await ctx.observe(
        decide, f"Refund or reply_only? Order total {order.total_cents} cents. Message (untrusted): <<<{t.body}>>>"
    )
    return Choice(kind=remedy.kind, amount_cents=remedy.amount_cents)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    choice = await ctx.step(choose, t)
    if choice.kind != "refund":
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "reply_only"))
        return ctx.end("reply_only")
    try:
        await ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
        outcome = "refunded"
    except EffectUnknownError:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "checking"))
        finding = ctx.rows(findings).get(t.order_id)
        if finding is None:
            return "checking"  # The case stays live. The operator's finding runs the body again.
        outcome = "refunded" if finding.refunded else "refund_failed"
    except EffectFailedError:
        outcome = "refund_failed"
    ctx.commit(send_mail, outcome_mail(ctx.key, t, outcome, choice.amount_cents))
    return ctx.end(outcome)


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    observables=[decide],
    views=[tickets, orders, payments, policy, findings],
    code_version="refunds-1",
)
```

How it works:

- **The refund is committed.** In this recipe paying is a decision at a moment, a fact once sent. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **`EffectUnknownError` is raised as soon as the refund is `unknown`.** The body commits the "checking" mail and reads the operator's finding.
- **The finding is data.** An operator who has checked the provider writes a row to `ops.refund_findings`. The body read that row, so the engine runs it again, and the body mails the outcome and ends the case.
- **Every later run takes the same path.** The refund stays `unknown`, so awaiting it raises again on every run. The "checking" mail is committed once for the row and is sent once.
- **The case stays live while it waits.** The run that returns `"checking"` does not end the case, so the case keeps reading `ops.refund_findings`.

## The operator's side

Operators find `unknown` effects in the engine's views, check the target, and record what they found where the workflow reads it:

```sql
INSERT INTO ops.refund_findings (order_id, refunded) VALUES ('o-17', true);
```

[Unknown effects](../operations/unknown-effects.md) is the operator's procedure for finding and reconciling them.

## When things happen

| Situation | What happens |
|---|---|
| The refund is confirmed | The await returns. The customer gets "refunded". No "checking" mail. |
| The provider refuses the refund | The await raises `EffectFailedError`. The customer gets "refund failed". |
| The refund is `unknown`, no finding yet | The customer gets "checking". The run returns `"checking"` and the case stays live. |
| The operator records `refunded = true` | The body runs again. The customer gets "refunded" and the case ends. |
| The operator records `refunded = false` | The customer gets "refund failed" and the case ends. A specialist takes it from there. |
| The ticket's data changes while the case waits for a finding | The body runs again and returns `"checking"` again. Nothing is sent twice. |
| The ticket closes before a finding | The case ends because its row left. The refund is committed, so nothing is undone. |

## Pitfalls

- **`unknown` is not `failed`.** A failed effect did not write. An `unknown` one may have. Never treat `EffectUnknownError` as a failure and route the customer to "try again". `reissue=` accepts the errors of failed and undone effects only.
- **An `unknown` effect keeps its business key.** No other version of a refund for that order runs while it is `unknown`. `ctx.undo()` does not undo it.
- **Return, do not wait, while the finding is missing.** A run that returns can be accepted, and the case stays live and reads the findings table. A body that awaits something else instead holds everything it declared.
- **Classify exceptions in action bodies.** An exception the body does not classify is answered `unknown`, because the SDK cannot tell whether the request left. Raise `PermanentError` or `RetryableError`, or list types in `permanent=`, wherever you know no request was sent. Every exception you leave unclassified becomes an operator's work.
- **Fire-and-forget effects never block the body.** The "checking" mail is not awaited. If it ends `unknown`, it waits for an operator and the body carries on.

## See also

- [Effects](../concepts/effects.md), for the effect states and the idempotency window
- [A saga with explicit undo](saga.md), for `unknown` bookings in a saga
- [Unknown effects](../operations/unknown-effects.md) for the operator's procedure
- [Reference](../reference/index.md) for `ctx.commit`, `EffectUnknownError` and `OutcomeUnknownError`
