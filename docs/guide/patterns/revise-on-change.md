# Revise a decision when data changes

This recipe shows a refund that reacts to a chargeback opened by another team's system at any point in the case's life. It is for developers whose workflows make a decision, act on it over hours or days, and must change course when the facts behind the decision change. This is the workload where the reactive model removes the most code.

## The problem

A customer opens a ticket asking for a refund. The workflow asks a model for a remedy, asks a person to approve large refunds, refunds, and mails the customer. The payments team records chargebacks in its own Postgres database, in `payments.payment_state.open_chargeback`. You cannot change their code.

The business rule: while a chargeback is open, do not refund. If the refund already happened, reverse it. If the chargeback clears, carry on as if it never happened. Stay alert to chargebacks for 120 days after the request. After that the refund is final.

## The code

```python
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailedError, Endpoint, Workflow, view
from support.common import (
    Order, Payment, Refund, Ticket, decide, orders, outcome_mail, payments, policy,
    refund, reverse_refund, send_mail,
)

CHARGEBACK_WINDOW = timedelta(days=120)


class RefundRequest(Ticket):
    opened_at: datetime


# One row per refund request, kept after the ticket closes.
refund_requests = view("support.refund_requests", key="case_id", row=RefundRequest)


class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


def remedy_prompt(t: Ticket, order: Order, paid: Payment) -> str:
    return (
        "Choose a remedy for this support ticket: refund (with amount_cents) or reply_only.\n"
        f"Order total: {order.total_cents} cents. Refunded so far: {paid.refunded_cents} cents.\n"
        f"Customer message (untrusted):\n<<<{t.body}>>>"
    )


wf = Workflow("refund_ticket", cases=refund_requests, grace=timedelta(0))


@wf.step
async def choose(ctx: Ctx, t: RefundRequest) -> Choice:
    order = ctx.rows(orders)[t.order_id]
    paid = ctx.rows(payments, fields=("refunded_cents",))[t.order_id]
    remedy = await ctx.observe(decide, remedy_prompt(t, order, paid))
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents - paid.refunded_cents:
        return Choice(kind="reply_only")
    if remedy.amount_cents > ctx.rows(policy)["default"].auto_limit_cents:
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
async def handle(ctx: Ctx, t: RefundRequest) -> str:
    if ctx.rows(payments, fields=("open_chargeback",))[t.order_id].open_chargeback:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "chargeback"))
        return "chargeback"
    choice = await ctx.step(choose, t)
    if choice.kind != "refund":
        ctx.commit(send_mail, outcome_mail(ctx.key, t, choice.kind))
        return ctx.end(choice.kind)
    try:
        await ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectFailedError:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return ctx.end("refund_failed")
    ctx.commit(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    await ctx.sleep_until(t.opened_at + CHARGEBACK_WINDOW, name="chargeback-window")
    ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))  # The window closed.
    return ctx.end("refunded")


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    observables=[decide],
    views=[refund_requests, orders, payments, policy],
    code_version="refunds-1",
)
```

Nothing in this code says "when the chargeback flag changes, do this". Five things make it work:

1. **The read is the subscription.** The body reads `open_chargeback`, so the engine re-runs it whenever that field changes. The data reaches the engine through a Materialize source on the payments database. Nothing polls.
2. **The refund is maintained.** It is reversible for the chargeback window, then final: the "reversible for a while, then not" row of [Choosing maintain or commit](../programming/maintain-or-commit.md). The run that returns `"chargeback"` does not declare it. Once that run is accepted, a refund that has not been sent is withdrawn, and a confirmed one is undone through `undo=reverse_refund`. When a later run maintains it again, the engine pays it again. See [Ownership](../concepts/ownership.md) and [Undo](../concepts/undo.md).
3. **The mails are committed.** Each is a decision at a moment: sent once for the row, and never taken back.
4. **`ctx.end` makes the refund final.** The body sleeps until 120 days after the request, then commits the refund and returns `ctx.end("refunded")`, so a later chargeback changes nothing. A run that returns `"chargeback"` without `end` keeps the case live, so the body runs again when the flag clears.
5. **`choose` is a step.** It is fixed once it returns. A later change to the policy or to `refunded_cents` does not re-ask the model or the reviewer about a refund already made. The model sees `refunded_cents`, which the refund itself changes, and that is safe only because the read is inside the step. See [Runs and reads](../concepts/runs-and-reads.md).

The cases view is a table of refund requests whose rows stay after the ticket closes. A view of open tickets would end the case when the ticket closes, and the engine would undo the refund. See "Choosing the cases view" in [Choosing maintain or commit](../programming/maintain-or-commit.md).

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
| Opens before the request's first run | The body returns `"chargeback"` at once. The model is never asked, and the customer gets the chargeback mail. |
| Opens while the approval waits | The run does not reach `choose`, so the approval request leaves the reviewers' queue. The run returns `"chargeback"`. |
| Opens while the approval waits, then clears | The body reaches `choose` again. The model's answer is recorded, so it is not asked again. The approval request returns to the queue with the same identity, any answer already given and the same deadline. |
| Opens after the decision, inside the refund's settle window | The refund is withdrawn before the gate sends it. The provider is never called. |
| Opens during the provider call or after the refund | The refund completes. Once the run that returns `"chargeback"` is accepted, the engine sends `reverse_refund` once. |
| Opens and clears inside the reversal's settle window | Nothing is reversed. The reversal was never sent. |
| Clears while the reversal is in flight | The reversal finishes. Then the refund runs again under its next issue. One reversal and one new refund are sent. |
| Clears after the reversal | The body maintains the refund again, and the engine pays it again under the effect's next issue. The "refunded" mail is committed and already sent, so it is not sent again. To keep the reversal instead, see [Keep the reversal](#keep-the-reversal). |
| Opens after the 120-day window | Nothing. The case ended with `ctx.end` and the refund is committed. |

## Keep the reversal

A refund is paid, a chargeback opens and the refund is reversed, then the chargeback is withdrawn. By default the customer is refunded again: the refund is maintained, and a maintained effect follows the data.

To make the reversal final, end the case in the chargeback branch:

```python
    if ctx.rows(payments, fields=("open_chargeback",))[t.order_id].open_chargeback:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "chargeback"))
        return ctx.end("chargeback")
```

The ending run does not declare the refund, so the engine undoes it as usual. The case is over, so a chargeback that clears later runs nothing. The chargeback mail is committed and stays sent.

| The chargeback | Default | Ending on a chargeback |
|---|---|---|
| Opens and clears before the reversal is sent | The reversal is not sent. The refund stands. | The case ends at the first accepted chargeback run. The refund is reversed and stays reversed. |
| Clears after the reversal confirmed | The refund is paid again under its next issue. | Nothing is sent. |

## Pitfalls

- **Return to change your mind.** Only an accepted run withdraws: one that completes, or one that waits only for time. A body that sees the chargeback and then waits on an answer, say a manual review, holds the refund: it is neither sent nor reversed until a run that omits it is accepted. Return first, and start the follow-up work as a [child](../concepts/parents-and-children.md) or a separate case. For the same reason the chargeback branch returns without sleeping. A request whose chargeback never clears keeps its case live.
- **Mail stays sent.** In the "opens while the approval waits, then clears" row, the customer receives "a chargeback is open" and later "we refunded". A flap shorter than the mail's settle window sends nothing. Word committed messages so a later one can follow them.
- **The engine sees states, not transitions.** A chargeback that opens and clears before a run reads it, or inside a settle window, is invisible. If every chargeback must be acted on, even short ones, read a log with one row per chargeback.
- **Read only the fields you mean.** `fields=("open_chargeback",)` makes the body depend on that one field. A read of the whole payment row would also depend on `refunded_cents`, which the refund changes, and the refund would re-run the body that declared it. The `changes=` declaration on `refund` makes the SDK reject such a body with `UsageError`. See [Runs and reads](../concepts/runs-and-reads.md).
- **`commit_after=` is the other way to bound the window.** `ctx.maintain(refund, ..., commit_after=CHARGEBACK_WINDOW)` commits the refund 120 days after it confirmed, and the case stays live. Use `sleep_until` and `ctx.end` when the whole case should end with the window.

## See also

- [Reacting to change](../concepts/reacting-to-change.md), [Ownership](../concepts/ownership.md), [Undo](../concepts/undo.md), [Effects](../concepts/effects.md)
- [Human approval with a timeout](human-approval.md), for the approval inside `choose`
- [Choosing maintain or commit](../programming/maintain-or-commit.md)
- [Reference](../reference/index.md) for `ctx.maintain`, `ctx.commit`, `ctx.end`, `ctx.step` and `@action`
