# Decisions that must not be revised

This recipe fixes a decision once it is made, so later changes to the data it was based on do not revise it. It is for developers whose business rules say "honour what we told the customer", and it ends with when a replay-based engine's default suits such a workflow better.

## The problem

By default, everything a body reads is live: if the value changes, the body runs again and may decide differently. That is what makes [revising a decision](revise-on-change.md) cheap. It is the wrong default for a price quote. A customer asks for a quote, gets one at today's price, and has 48 hours to accept. If the catalogue price changes in between, the customer must still pay the quoted price, and the quote mail must not be resent with another number.

## The code

```python
from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_agents.sdk import (
    Ctx, EffectFailedError, Endpoint, Idempotent, Retry, SignalTimeoutError, Workflow, action, view,
)
from support.clients import provider
from support.common import DAY, Email, send_mail

QUOTE_VALID = timedelta(hours=48)


class Price(BaseModel):
    unit_cents: int


prices = view("catalog.prices", key="sku", row=Price)


class QuoteRequest(BaseModel):
    customer_id: str
    sku: str
    quantity: int


class LockedQuote(BaseModel):
    sku: str
    quantity: int
    total_cents: int
    quoted_at: datetime


class Charge(BaseModel):
    quote_id: str
    customer_id: str
    amount_cents: int


@action(
    "payments.charge",
    key=("quote_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def charge(args: Charge, idempotency_key: str) -> str:
    return await provider.charge(args.customer_id, args.amount_cents, idempotency_key=idempotency_key)


wf = Workflow("quote")


@wf.step
async def lock_price(ctx: Ctx, req: QuoteRequest) -> LockedQuote:
    """Reads the price once. Fixed once it returns and is sealed."""
    price = ctx.get(prices, req.sku)
    return LockedQuote(sku=req.sku, quantity=req.quantity,
                       total_cents=price.unit_cents * req.quantity, quoted_at=ctx.now)


@wf.run
async def quote(ctx: Ctx, req: QuoteRequest) -> str:
    q = await ctx.step(lock_price, req)
    ctx.act(send_mail, Email(ref=ctx.key, purpose="quote", customer_id=req.customer_id,
                             subject="Your quote", body=f"{q.quantity} x {q.sku}: {q.total_cents / 100:.2f}"))
    try:
        await ctx.signal("accepted", timeout=QUOTE_VALID)
    except SignalTimeoutError:
        return "expired"
    try:
        await ctx.act(charge, Charge(quote_id=ctx.key, customer_id=req.customer_id, amount_cents=q.total_cents))
    except EffectFailedError:
        return "charge_failed"
    return "charged"


ENDPOINT = Endpoint([wf], actions=[charge, send_mail], views=[prices], code_version="quotes-1")
```

Your application sends the customer's acceptance with `client.send("quote", quote_id, "accepted")`.

The price is read inside the step `lock_price`. A step is live while it runs and fixed once it returns and the runtime seals it. After the seal, a later run of the body reads the step's sealed result instead of running it, whatever `catalog.prices` says. The quote mail and the charge are built from the sealed result, so they never change. The body reads nothing else that changes, and it does not call `ctx.keep_open`, so once it returns the case is sealed and nothing re-runs it. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

## Four ways to stop reacting

| Technique | What it fixes | Use it when |
|---|---|---|
| Read inside a `@wf.step` | The step's result, once sealed. Its reads stop counting. | A decision must be made once from the data as it was. This recipe, and the `choose` steps of the refund recipes. |
| Call a tool without `expire_after` | The tool's first answer, for the life of the case. | The fact comes from an API, not a view. The answer is the case's memory of what it observed. |
| Return without `ctx.keep_open` | The whole case, at its seal. | Nothing after the decision should be seen. |
| `ctx.first(..., name=)` | Which of several waits won, once sealed. | A race, such as an answer against a deadline, must not be re-decided when a loser resolves later. |

`ctx.now` is the time of the run's snapshot. Inside a step it is fixed with the step, which is why `quoted_at` above is stable.

## When the data changes

| The price | What happens |
|---|---|
| Changes after `lock_price` is sealed | Nothing. The sealed step's read stops counting. |
| Changes before `lock_price` is sealed | The step runs again with the new price, and the quote is built from that. The quote mail declared with the old price is withdrawn while inside its settle window. |
| Changes after the customer accepts | Nothing. The charge uses the sealed total. |
| Changes after the case is sealed | Nothing. A sealed case is never run again. |

## Pitfalls

- **A read outside a step is live.** This is the opposite of a replay engine's default, and it fails silently: a price read in the body instead of the step re-runs the body on every price change. The quote mail with the new number is a second version of a business key that the mail already sent holds, so the customer never sees it, while the charge goes out at the new price. Put every read that a fixed decision depends on inside the step.
- **A step is live until it is sealed.** Between the run that executes the step and its seal there is a short interval in which a change re-runs it. Settle windows on the effects that follow keep them from going out with a value the step did not keep.
- **Do not read what your own effect changes outside a step.** The body would see its own effect and decide differently. Declare `changes=` on the action and the SDK rejects such a body.
- **A sealed step is fixed for its arguments.** Calling it with other arguments is another step instance. Use `key=` to make a changed argument an error instead, `StepInputChangedError`.

## When a replay engine is the better fit

In a replay-based engine, a value a step read stays read: the recorded result is the default, and reacting to change is the code you add. In mz-agents, reacting is the default and fixing a value is the code you add. If most of your workflow consists of decisions that must stand once made, from data that you do not want to watch, the replay engine's default matches your rules and asks less discipline of every author. Choose mz-agents when the decisions that must be revised mid-flight are the hard part, and fix the few that must stand with steps.

## See also

- [Acceptance and seals](../concepts/acceptance-and-seals.md), [Runs and reads](../concepts/runs-and-reads.md), [Reacting to change](../concepts/reacting-to-change.md)
- [Revise a decision when data changes](revise-on-change.md), the opposite case
- [Reference](../reference/index.md) for `@wf.step`, `ctx.step`, `ctx.tool(expire_after=)` and `ctx.first`
