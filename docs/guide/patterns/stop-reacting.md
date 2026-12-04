# Decisions that must not be revised

This recipe fixes a decision once it is made, so later changes to the data it was based on do not revise it. It is for developers whose business rules say "honour what we told the customer", and it ends with when a replay-based engine's default suits such a workflow better.

## The problem

By default, everything a body reads is live: if the value changes, the body runs again and may decide differently. That is what makes [revising a decision](revise-on-change.md) cheap. It is the wrong default for a price quote. A customer asks for a quote, gets one at today's price, and has 48 hours to accept. If the catalogue price changes in between, the customer must still pay the quoted price, and the quote mail must not be resent with another number.

## The code

```python
from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_workflows import (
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
    price = ctx.rows(prices)[req.sku]
    return LockedQuote(sku=req.sku, quantity=req.quantity,
                       total_cents=price.unit_cents * req.quantity, quoted_at=ctx.now)


@wf.run
async def quote(ctx: Ctx, req: QuoteRequest) -> str:
    q = await ctx.step(lock_price, req)
    ctx.commit(send_mail, Email(ref=ctx.key, purpose="quote", customer_id=req.customer_id,
                                subject="Your quote", body=f"{q.quantity} x {q.sku}: {q.total_cents / 100:.2f}"))
    try:
        await ctx.signal("accepted", timeout=QUOTE_VALID)
    except SignalTimeoutError:
        return ctx.end("expired")
    try:
        await ctx.commit(charge, Charge(quote_id=ctx.key, customer_id=req.customer_id, amount_cents=q.total_cents))
    except EffectFailedError:
        return ctx.end("charge_failed")
    return ctx.end("charged")


ENDPOINT = Endpoint([wf], actions=[charge, send_mail], views=[prices], code_version="quotes-1")
```

Your application sends the customer's acceptance with `client.send("quote", quote_id, "accepted")`.

The price is read inside the step `lock_price`. A step is live while it runs and fixed once it returns and the runtime seals it. After the seal, a later run of the body reads the step's sealed result instead of running it, whatever `catalog.prices` says. The quote mail and the charge are built from the sealed result, so they never change. Both are committed: each is a decision at a moment, a fact once sent. Every path ends with `ctx.end`, so once the case ends nothing re-runs it. See [Acceptance and seals](../concepts/acceptance-and-seals.md) and [Choosing maintain or commit](../programming/maintain-or-commit.md).

## Five ways to stop reacting

| Technique | What it fixes | Use it when |
|---|---|---|
| Read inside a `@wf.step` | The step's result, once sealed. Its reads stop counting. | A decision must be made once from the data as it was. This recipe, and the `choose` steps of the refund recipes. |
| Call an observable without `expire_after` | The observable's first answer, for the life of the case. | The fact comes from an API, not a view. The answer is the case's memory of what it observed. |
| `ctx.commit` | One effect, once sent. No later run, departure or stop takes it back. | The effect is a decision at a moment: a mail, a charge, an order. |
| `return ctx.end(value)` | The whole case. It keeps what was committed, and a run that ends while it maintains an effect fails: commit what stays first. | Nothing after the decision should be seen. |
| `ctx.first(..., name=)` | Which of several waits won, once sealed. | A race, such as an answer against a deadline, must not be re-decided when a loser resolves later. |

`ctx.now` is the time of the run's snapshot. Inside a step it is fixed with the step, which is why `quoted_at` above is stable.

## When the data changes

| The price | What happens |
|---|---|
| Changes after `lock_price` is sealed | Nothing. The sealed step's read stops counting. |
| Changes before `lock_price` is sealed | The step runs again with the new price, and the quote is built from that. While the quote mail is inside its settle window, it goes out with the price the step keeps. |
| Changes after the customer accepts | Nothing. The charge uses the sealed total. |
| Changes after the case ended | Nothing. An ended case is never run again. |

## Pitfalls

- **A read outside a step is live.** This is the opposite of a replay engine's default, and it fails silently: a price read in the body instead of the step re-runs the body on every price change. The quote mail is committed and already sent, so the new number sends nothing and the engine records a notice, while the charge goes out at the new price. Put every read that a fixed decision depends on inside the step.
- **A step is live until it is sealed.** Between the run that executes the step and its seal there is a short interval in which a change re-runs it. Settle windows on the effects that follow keep them from going out with a value the step did not keep.
- **Do not read what your own effect changes outside a step.** The body would see its own effect and decide differently. Declare `changes=` on the action and the SDK rejects such a body.
- **A sealed step is fixed for its arguments.** Calling it with other arguments is another step instance. Use `key=` to make a changed argument an error instead, `StepInputChangedError`.

## How long a case reacts

A case reacts for as long as it lives. Give it the lifetime the business rule says, in one of three ways:

- **The cases view.** A case ends when its row leaves. A view of open tickets, of recalled orders or of past-due invoices ends each case when the reason for it goes away, and what the case maintained is undone. See [Fan out over a changing set](changing-membership.md).
- **`sleep_until` and `ctx.end`.** A body that sleeps until a deadline taken from the data, then returns `ctx.end(...)`, reacts until the deadline, then commits what stays and ends. The refund in [Revise a decision when data changes](revise-on-change.md) does this with a 120-day chargeback window:

  ```python
  ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=amount))
  await ctx.sleep_until(t.opened_at + timedelta(days=120), name="chargeback-window")
  ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=amount))
  return ctx.end("refunded")
  ```

  The sleeping run is the case's decision until the deadline: it waits only for time, so the engine accepts it, and the refund it maintains stands.

- **`commit_after=` or `commit_at=`.** One maintained effect becomes committed that long after it confirmed, or at that time, while the case stays live for everything else:

  ```python
  ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=amount), commit_after=timedelta(days=120))
  ```

A case with none of these, on a view whose rows never leave, lives and reads for as long as its row exists. See the note on long-lived cases in [Track a policy with an entitlement](tracked-entitlement.md#long-lived-cases).

## When a replay engine is the better fit

In a replay-based engine, a value a step read stays read: the recorded result is the default, and reacting to change is the code you add. In mz-workflows, reacting is the default and fixing a value is the code you add. If most of your workflow consists of decisions that must stand once made, from data that you do not want to watch, the replay engine's default matches your rules and asks less discipline of every author. Choose mz-workflows when the decisions that must be revised mid-flight are the hard part, and fix the few that must stand with steps.

## See also

- [Acceptance and seals](../concepts/acceptance-and-seals.md), [Runs and reads](../concepts/runs-and-reads.md), [Reacting to change](../concepts/reacting-to-change.md)
- [Revise a decision when data changes](revise-on-change.md), the opposite case
- [Choosing maintain or commit](../programming/maintain-or-commit.md)
- [Reference](../reference/index.md) for `@wf.step`, `ctx.step`, `ctx.commit`, `ctx.end`, `ctx.maintain(commit_after=)`, `ctx.observe(expire_after=)` and `ctx.first`
