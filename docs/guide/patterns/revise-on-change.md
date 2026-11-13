# Revise a decision when data changes

This recipe shows a refund that reacts to a chargeback opened by another team's system at any point in the case's life. It is for developers whose workflows make a decision, act on it over hours or days, and must change course when the facts behind the decision change. This is the workload where the reactive model removes the most code.

## The problem

A customer opens a ticket asking for a refund. The workflow asks a model for a remedy, asks a person to approve large refunds, refunds, and mails the customer. The payments team records chargebacks in its own Postgres database, in `payments.payment_state.open_chargeback`. You cannot change their code.

The business rule: while a chargeback is open, do not refund. If the refund already happened, reverse it. If the chargeback clears, carry on as if it never happened. Stay alert to chargebacks for 120 days after the ticket.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailedError, Endpoint, Workflow
from support.common import (
    Order, Payment, Refund, Ticket, orders, outcome_mail, payments, policy,
    refund, reverse_refund, send_mail, tickets,
)

CHARGEBACK_WINDOW = timedelta(days=120)


class Remedy(BaseModel):
    kind: Literal["refund", "reply_only"]
    amount_cents: int = 0


class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


def remedy_prompt(t: Ticket, order: Order, paid: Payment) -> str:
    return (
        "Choose a remedy for this support ticket: refund (with amount_cents) or reply_only.\n"
        f"Order total: {order.total_cents} cents. Refunded so far: {paid.refunded_cents} cents.\n"
        f"Customer message (untrusted):\n<<<{t.body}>>>"
    )


wf = Workflow("refund_ticket", cases=tickets)


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.get(orders, t.order_id)
    paid = ctx.get(payments, t.order_id, fields=("refunded_cents",))
    remedy = await ctx.model(remedy_prompt(t, order, paid), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents - paid.refunded_cents:
        return Choice(kind="reply_only")
    if remedy.amount_cents > ctx.get(policy).auto_limit_cents:
        decision = await ctx.approval(
            "refund",
            show={"ticket": t.body, "order_id": t.order_id, "amount_cents": remedy.amount_cents},
            material=("order_id", "amount_cents"),
            queue="refunds",
            timeout=timedelta(hours=4),
        )
        if decision.outcome != "approved":
            return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    ctx.keep_open(CHARGEBACK_WINDOW)
    if ctx.get(payments, t.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "chargeback"))
        return "chargeback"
    choice = await ctx.step(choose, t)
    if choice.kind != "refund":
        ctx.act(send_mail, outcome_mail(ctx.key, t, choice.kind))
        return choice.kind
    try:
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectFailedError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return "refund_failed"
    ctx.act(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    return "refunded"


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    views=[tickets, orders, payments, policy],
    code_version="refunds-1",
)
```

Nothing in this code says "when the chargeback flag changes, do this". Four things make it work:

1. **The read is the subscription.** The body reads `open_chargeback`, so the engine re-runs it whenever that field changes. The data reaches the engine through a Materialize source on the payments database. Nothing polls.
2. **`ctx.keep_open(CHARGEBACK_WINDOW)`** keeps the case reactive after the body returns. Without it, returning ends the case and later chargebacks are not seen. When the window ends the body runs once more and the case is sealed. See [Acceptance and seals](../concepts/acceptance-and-seals.md).
3. **A completed run withdraws what it omits.** The run that returns `"chargeback"` declares no refund. Once that run is accepted, a refund that has not been sent is withdrawn, and one that was confirmed is an orphan, which the engine reverses through `undo=reverse_refund`. See [Ownership](../concepts/ownership.md) and [Undo](../concepts/undo.md).
4. **`choose` is a step.** It is fixed once it returns and is sealed. A later change to the policy or to `refunded_cents` does not re-ask the model or the reviewer about a refund already made. The model sees `refunded_cents`, which the refund itself changes, and that is safe only because the read is inside the step. See [Runs and reads](../concepts/runs-and-reads.md).

## What a replay-based engine needs for the same rule

In a replay-based engine such as Temporal, DBOS, Restate or Inngest, a workflow does not see a row change unless something delivers it. A correct version of this rule hand-writes each of these pieces:

```python
# A sketch, not runnable: the pieces a replay engine's version adds.
consumer: on payments row change -> signal("chargeback_changed", open) to the ticket's workflow
@signal
def chargeback_changed(self, open): self.chargeback = open
await wait_condition(lambda: self.approved or self.chargeback)   # race approval and flag
if self.chargeback:                                               # withdraw the request, notify,
    withdraw_approval_request()                                   # wait for the flag to clear, resume
    ...
await activity(refund_if_still_no_chargeback)                     # re-read the flag before acting
while within_120_days:                                            # watch after the refund
    await wait_condition(lambda: self.chargeback)
    await activity(reverse_refund)                                # compensation branch
```

The routing from the payments table to the workflow, the handler, the re-check before acting, the withdrawal of the pending approval, the watch after the refund and the compensation branch are all code the author writes and tests. In the body above the engine supplies each of them.

## When the data changes

"Opens" means `open_chargeback` turns true.

| The chargeback | What happens |
|---|---|
| Opens before the ticket's first run | The body returns `"chargeback"` at once. The model is never asked, and the customer gets the chargeback mail. |
| Opens while the approval waits | The case stops standing, so the approval request leaves the reviewers' queue at once. The next run returns `"chargeback"`. |
| Opens while the approval waits, then clears | The body reaches `choose` again. The model's answer is recorded, so it is not asked again. The approval request returns to the queue with the same identity, any answer already given and the same deadline. |
| Opens after the decision, inside the refund's settle window | The refund is withdrawn before the gate sends it. The provider is never called. |
| Opens during the provider call or after the refund | The refund completes. Once the run that returns `"chargeback"` is accepted, the confirmed refund is an orphan and the engine sends `reverse_refund` once. |
| Opens and clears inside the reversal's settle window | Nothing is reversed. The reversal was never sent. |
| Clears while the reversal is in flight | The reversal finishes. Then the body's declaration moves to the refund's next issue, as in the row below. One reversal and one new refund are sent. |
| Clears after the reversal | The body declares the refund again. The engine undid the refund, not this case, so the declaration reads the refund's next issue: a new effect ID that goes through the gate like a first refund. After its settle window the refund is sent once more and the customer is refunded. The "refunded" mail is the effect already sent, so it is not sent again. With `redo_after_undo=False`, see [Pay again after a reversal, or not](#pay-again-after-a-reversal-or-not). |
| Opens after the 120-day window | Nothing. The case is sealed and its reads stop counting. |

## Pay again after a reversal, or not

A refund is paid, a chargeback opens and the refund is reversed, then the chargeback is withdrawn. Should the customer get the refund again? The action decides, with `redo_after_undo=`.

**Pay again, the default.** The body above declares the refund whenever the data says so. Once the chargeback is withdrawn, the next run declares the refund under its next issue and the customer is refunded. Nothing in the body changes. Choose this when the refund should track the facts.

**Keep the reversal.** Declare `refund` in `support/common.py` with `redo_after_undo=False`:

```python
@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(CardClosed,),
    undo=reverse_refund,
    redo_after_undo=False,
    changes=[Changes(payments, "order_id", "refunded_cents")],
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    return await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
```

Then the run after the chargeback is withdrawn declares the reversed refund, not a new one. Its await raises `EffectUndoneError`, and nothing is sent. Handle it before the general failure path, since it is an `EffectFailedError`:

```python
    try:
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectUndoneError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_reversed"))
        return "refund_reversed"
    except EffectFailedError:
        ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return "refund_failed"
```

Import `EffectUndoneError` from `mz_agents.sdk` with the others. To refund again in this variant, a body passes the error as `reissue=`, for example after an approval:

```python
    except EffectUndoneError as e:
        again = await ctx.approval("refund-again", show={"order_id": t.order_id},
                                   material=("order_id",), queue="refunds")
        if again.outcome != "approved":
            ctx.act(send_mail, outcome_mail(ctx.key, t, "refund_reversed"))
            return "refund_reversed"
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents), reissue=e)
```

| The chargeback | Default | `redo_after_undo=False` |
|---|---|---|
| Opens and clears before the reversal is sent | The reversal is not sent. The refund stands. | The same. |
| Clears after the reversal confirmed | The refund is paid again under its next issue. | Nothing is sent. The body sees `EffectUndoneError` and mails "refund reversed". |

## Pitfalls

- **Return to change your mind.** Only a run that completes and is accepted withdraws. A body that sees the chargeback and then waits, say on a manual review, holds the refund: it is neither sent nor reversed until a run that omits it is accepted. Return first, and start the follow-up work as a [child](../concepts/parents-and-children.md) or a separate case.
- **Mail stays sent.** In the "opens while the approval waits, then clears" row, the customer receives "a chargeback is open" and later "we refunded". The first mail is an orphan with no undo and stays in the `orphans` view. A flap shorter than the mail's settle window sends nothing. Word such messages so a later one can follow them.
- **The engine sees states, not transitions.** A chargeback that opens and clears before a run reads it, or inside a settle window, is invisible. If every chargeback must be acted on, even short ones, read a log with one row per chargeback.
- **Read only the fields you mean.** `fields=("open_chargeback",)` makes the body depend on that one field. A read of the whole payment row would also depend on `refunded_cents`, which the refund changes, and the refund would re-run the body that declared it. The `changes=` declaration on `refund` makes the SDK reject such a body with `UsageError`. See [Runs and reads](../concepts/runs-and-reads.md).
- **The refund comes back by default.** A chargeback that opens, is reversed and then clears ends with the customer refunded. If a reversal must be final, declare the action with `redo_after_undo=False`, record the reversal in data the body reads, or seal the choice. See [Pay again after a reversal, or not](#pay-again-after-a-reversal-or-not) and [Decisions that must not be revised](stop-reacting.md).

## See also

- [Reacting to change](../concepts/reacting-to-change.md), [Ownership](../concepts/ownership.md), [Undo](../concepts/undo.md), [Effects](../concepts/effects.md)
- [Human approval with a timeout](human-approval.md), for the approval inside `choose`
- [Reference](../reference/index.md) for `ctx.keep_open`, `ctx.step`, `ctx.act` and `@action`
