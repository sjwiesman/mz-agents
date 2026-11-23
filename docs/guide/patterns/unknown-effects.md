# Report an unknown effect

This recipe handles a refund whose outcome the engine cannot determine: it tells the customer at once that the refund is being checked, then waits for an operator's decision and acts on it. It is for developers whose workflows must keep a customer informed while a person reconciles a write that may or may not have happened.

## The problem

An effect is `unknown` when the engine cannot tell whether it happened and cannot safely try again. For a refund this happens when the provider's response is lost and the idempotency window has closed, or when every attempt inside the window was answered with an exception the action body did not classify. Paying twice is worse than paying late, so the engine never resends an `unknown` effect on its own. An operator looks at the provider and decides.

By default, `await ctx.act(...)` on an `unknown` effect waits for that decision. The customer hears nothing until then. This workflow wants the customer to hear "we are confirming your refund" immediately, and the final outcome once the operator decides.

## The code

```python
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import (
    Ctx, EffectAbandonedError, EffectFailedError, EffectUnknownError, Endpoint, Workflow,
)
from support.common import (
    Refund, Ticket, decide, orders, outcome_mail, payments, policy, refund, reverse_refund, send_mail, tickets,
)


class Choice(BaseModel):
    kind: Literal["refund", "reply_only"]
    amount_cents: int = 0


wf = Workflow("refund_ticket", cases=tickets)


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.get(orders, t.order_id)
    remedy = await ctx.tool(
        decide, f"Refund or reply_only? Order total {order.total_cents} cents. Message (untrusted): <<<{t.body}>>>"
    )
    return Choice(kind=remedy.kind, amount_cents=remedy.amount_cents)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    choice = await ctx.step(choose, t)
    if choice.kind != "refund":
        ctx.act(send_mail, outcome_mail(ctx.key, t, "reply_only"))
        return "reply_only"
    args = Refund(order_id=t.order_id, amount_cents=choice.amount_cents)
    try:
        await ctx.act(refund, args, on_unknown="raise")
    except EffectUnknownError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "checking"))
        try:
            await ctx.act(refund, args)  # Waits for the operator's decision.
        except EffectAbandonedError:
            ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
            return "refund_abandoned"
        except EffectFailedError:
            ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
            return "refund_failed"
    except EffectFailedError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return "refund_failed"
    ctx.act(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    return "refunded"


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    tools=[decide],
    views=[tickets, orders, payments, policy],
    code_version="refunds-1",
)
```

How it works:

- **`on_unknown="raise"`** makes this one `await` raise `EffectUnknownError` as soon as the refund is `unknown`, instead of waiting. The body sends the "checking" mail.
- **The second `ctx.act` declares the same effect** with the default `on_unknown="wait"`. It waits until an operator decides, then applies the decision:

  | Decision | What the second `await` does |
  |---|---|
  | `done` | Returns the result the operator recorded, a `RefundReceipt` here. The operator found the refund at the provider. |
  | `reissue` | Sends the refund again under a new issue, with a new idempotency key, and returns that outcome. The operator accepts that the refund may be paid twice. |
  | `abandon` | Raises `EffectAbandonedError`, a subclass of `EffectFailedError`. |

- **Every later run takes the same path.** The refund stays `unknown` whatever the operator decides, so the first `await` raises again on every run. The "checking" mail is the same effect each time and is sent once. The second `await` reads the decision, which is written once and never changes.

## The operator's side

Operators list the effects that need a decision and record one, from code or the CLI:

```python
for e in client.unknown_effects():
    if e.decision is None:
        print(e.effect_id, e.workflow, e.case_id, e.action, e.args, e.error)

client.decide(effect_id, "done", by="ana@example.com",
              result={"refund_id": "re_123"}, note="Found at the provider")
```

```
mz-agents decide <effect_id> done --by ana --result '{"refund_id": "re_123"}'
mz-agents decide <effect_id> reissue --by ana
mz-agents decide <effect_id> abandon --by ana
```

`Client.decide(effect_id, choice, *, by, result=None, note=None)` refuses an effect that is not `unknown`, an effect that already has a decision, and a `result` given with any choice but `done`. See [Operations](../operations/index.md).

## When things happen

| Situation | What happens |
|---|---|
| The refund is confirmed | The first `await` returns. The customer gets "refunded". No "checking" mail. |
| The provider refuses the refund | The first `await` raises `EffectFailedError`. The customer gets "refund failed". |
| The refund is `unknown`, no decision yet | The customer gets "checking". The run waits on the second `await`. The case still stands, so its other effects are admitted. |
| The operator decides `done` | The second `await` returns the recorded receipt. The customer gets "refunded". |
| The operator decides `reissue`, and the reissue is confirmed | The refund is sent again and returns its receipt. The customer gets "refunded". |
| The operator decides `reissue`, and the reissue also ends `unknown` | The second `await` waits again, this time for a decision on the reissue. |
| The operator decides `abandon` | The customer gets "refund failed" and the case returns `"refund_abandoned"`. |
| The ticket's data changes while the case waits for the decision | The body runs again and reaches the same `await`. The wait continues. |

## Pitfalls

- **`unknown` is not `failed`.** A failed effect did not write. An `unknown` one may have. Never treat `EffectUnknownError` as a failure and route the customer to "try again". `reissue=` accepts the errors of `failed` and `compensated` effects only. It refuses `EffectUnknownError` and `EffectAbandonedError` with `UsageError`, so the SDK never reissues an `unknown` effect on the body's own say-so.
- **Catch `EffectAbandonedError` before `EffectFailedError`.** It is a subclass, so the more general handler would catch it first.
- **A decision of `done` is not `confirmed`.** The effect stays `unknown` with its business key, and `ctx.undo()` does not undo it. If the refund must be reversible after `done`, reverse it explicitly.
- **Classify exceptions in action bodies.** An exception the body does not classify is answered `unknown`, because the SDK cannot tell whether the request left. Raise `PermanentError` or `RetryableError`, or list types in `permanent=` or `retryable=`, wherever you know no request was sent. Every exception you leave unclassified becomes an operator's work.
- **Fire-and-forget effects never block the body.** The "checking" mail is not awaited. If it ends `unknown`, it waits in the operator's list and the body carries on.

## See also

- [Effects](../concepts/effects.md), for the effect states and the idempotency window
- [A saga with explicit undo](saga.md), for `unknown` bookings in a saga
- [Operations](../operations/index.md) for working the list of unknown effects
- [Reference](../reference/index.md) for `ctx.act(on_unknown=)`, `EffectUnknownError`, `EffectAbandonedError` and `Client.decide`
