# Human approval with a timeout

This recipe asks a person to approve a refund, escalates to a second queue if nobody answers in time, and treats silence after that as a decline. It is for developers who build review queues and must decide what happens when reviewers are slow, change their answer, or are asked about something that has since changed.

## The problem

Refunds above the policy's auto limit need a reviewer in the `refunds` queue. A reviewer may approve, reject, or edit the amount. If nobody answers in four hours, the request moves to the `refunds-leads` queue for another 24 hours. If nobody answers there either, the refund is declined. A reviewer's answer must not be asked again because a later run of the body reworded the request.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, ValidationError

from mz_workflows import Ctx, Decision, EffectFailedError, Endpoint, Workflow
from support.common import (
    Refund, Ticket, decide, orders, outcome_mail, payments, policy, refund, reverse_refund, send_mail, tickets,
)


class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


class Proposal(BaseModel):
    """What the reviewer sees. `order_id` and `amount_cents` are material."""
    order_id: str
    amount_cents: int
    ticket: str
    model_rationale: str


wf = Workflow("refund_ticket", cases=tickets, grace=timedelta(0))


def approved_amount(d: Decision, proposal: Proposal, total_cents: int) -> int | None:
    """The amount a reviewer approved, or None. An edit is validated and bounded like model output."""
    if d.outcome == "approved":
        return proposal.amount_cents
    if d.outcome == "edited":
        try:
            edited = Proposal.model_validate(d.edited)
        except ValidationError:
            return None
        if edited.order_id == proposal.order_id and 0 < edited.amount_cents <= total_cents:
            return edited.amount_cents
    return None


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order = ctx.rows(orders)[t.order_id]
    remedy = await ctx.observe(
        decide, f"Refund or reply_only? Order total {order.total_cents} cents. Message (untrusted): <<<{t.body}>>>"
    )
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    if remedy.amount_cents <= ctx.rows(policy)["default"].auto_limit_cents:
        return Choice(kind="refund", amount_cents=remedy.amount_cents)

    proposal = Proposal(order_id=t.order_id, amount_cents=remedy.amount_cents,
                        ticket=t.body, model_rationale=remedy.rationale)
    material = ("order_id", "amount_cents")
    first = await ctx.approval("refund", show=proposal, material=material,
                               queue="refunds", timeout=timedelta(hours=4))
    decision = first
    if first.outcome == "timed_out":
        decision = await ctx.approval("refund-escalated", show=proposal, material=material,
                                      queue="refunds-leads", timeout=timedelta(hours=24))
    amount = approved_amount(decision, proposal, order.total_cents)
    if amount is None:
        return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=amount)


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    choice = await ctx.step(choose, t)  # Decide first: the approvals are in the step.
    if choice.kind != "refund":
        ctx.commit(send_mail, outcome_mail(ctx.key, t, choice.kind))
        return ctx.end(choice.kind)
    try:
        await ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectFailedError:
        ctx.commit(send_mail, outcome_mail(ctx.key, t, "refund_failed"))
        return ctx.end("refund_failed")
    ctx.commit(send_mail, outcome_mail(ctx.key, t, "refunded", choice.amount_cents))
    ctx.commit(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    return ctx.end("refunded")


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    observables=[decide],
    views=[tickets, orders, payments, policy],
    code_version="refunds-1",
)
```

A reviewers' observable lists and answers requests through `Client`:

```python
from mz_workflows.client import Client

with Client("postgres://materialize@localhost:6875/materialize") as client:
    requests = client.approvals("refunds")      # Open requests: case_id, name, show, material, ...
    request = requests[0]
    client.respond(request, "approved", approver="ana@example.com", note="Long-standing customer")
    # Or approve a smaller amount:
    client.respond(request, "edited", approver="ana@example.com",
                   edited={**request.show, "amount_cents": 2500})
```

`ctx.approval(name, show=, material=, queue=, timeout=)` posts a request and reads the answer. Awaiting it returns a `Decision` whose `outcome` is `"approved"`, `"rejected"`, `"edited"` or `"timed_out"`. The answer binds to the `material` fields of `show`: a run that changes only other fields, such as the rationale, keeps the answer already given. A run that changes a material field opens a new request, and the old one leaves the queue unanswered. The deadline is fixed by the first run that asks, and an answer that arrives after it is ignored. See [Time](../concepts/time.md).

The approvals sit inside the step `choose`. Once the step returns and is sealed, a later change to the policy or the order does not ask anyone again. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

The body maintains the refund only after the step returns. The refund is maintained until it confirms, then the body commits it and ends. The mails are committed.

## Decide before you maintain

An effect maintained before `await ctx.approval(...)` stays declared while the person decides. The run waits at the approval, and a run that waits holds what it declared, so the gate sends the effect once its settle window passes, before anyone answered. A rejection then undoes it.

```python
# The refund is paid while the reviewer decides, and reversed if they reject.
ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=amount))
decision = await ctx.approval("refund", show=proposal, material=material, queue="refunds")
```

When the effect must wait for the answer, decide first: ask for the approval, ideally inside a step, and maintain or commit only after it returns, as `handle` above does.

## Tentative until a person confirms

Some effects should be in force at once and become permanent only when a person confirms them: a fraud flag, a hold on an account. Maintain the effect while the evidence supports it, and commit it when the confirmation arrives. Read the confirmation as data, so the body does not wait on it:

```python
@reviewer.run
async def review(ctx: Ctx, a: Account) -> str:
    ref = AccountRef(account=ctx.key)
    ruling = ctx.rows(rulings).get(ctx.key)              # Written by the analysts' observable.
    if ruling is not None and ruling.fraud:
        await ctx.commit(flag, ref)                      # The maintained flag, committed without a second send.
        return ctx.end("confirmed")
    if await ctx.observe(score, a.activity) == "high":
        ctx.maintain(flag, ref)                          # Undone if the score drops or the account leaves the view.
        return "high"
    return "low"
```

`ctx.commit` on an effect the case maintains with the same args turns it into a committed one and sends nothing. Before the ruling, the flag follows the score: a low score undoes it, and a high score flags the account again. See [Choosing maintain or commit](../programming/maintain-or-commit.md).

## When the data changes

| Situation | What happens |
|---|---|
| A reviewer approves within four hours | The step returns the refund. The escalation is never asked. |
| Nobody answers in four hours | The first request times out and leaves the `refunds` queue. The escalated request appears in `refunds-leads`. |
| A reviewer answers the first request after its deadline | The answer is ignored. The first request stays `timed_out`. |
| Nobody answers in the escalated queue either | The refund is declined. |
| A reviewer changes an answer before the step is sealed | A later answer to the same request replaces an earlier one, and the step re-runs with it. After the seal, the step's result is fixed. |
| The model's rationale changes on a re-run | The request keeps its identity, its answer and its deadline. |
| The order total changes, and the model proposes another amount | The material changed. A new request opens with no answer, and the old one leaves the queue. |
| The case stops standing while the request waits, for example because a read changed and the run was rolled back | The request leaves the queue at once. It returns with its answer and deadline when the case stands again. |
| The policy's auto limit rises after the step was sealed | Nothing. The sealed step's reads stop counting. |

## Pitfalls

- **Maintain after the approval, not before.** An effect maintained before the body awaits an approval is sent while the person decides. See [Decide before you maintain](#decide-before-you-maintain).
- **Put approvals inside a step.** Outside a step, the approval is part of the live body, and a change to anything the body read before it can re-run the request logic, change the material, and open a new request.
- **Validate edits like model output.** `Decision.edited` is raw JSON from a person. Validate it and apply the same bounds you apply to the model. The `approved_amount` helper above does both.
- **Choose material fields deliberately.** Material fields are what the answer is about. Leave the explanatory text out of `material`, or a reworded prompt discards the reviewer's answer.
- **A timeout is an outcome, not an error.** `ctx.approval` never raises for a timeout. It returns `outcome == "timed_out"`, and the body decides what silence means.
- **One request per case.** Two tickets about the same refund ask two separate approvals. If one answer must cover several cases, ask in a [shared child](shared-work.md) keyed by what the answer is about.
- **Map requests back to cases.** A request raised inside a step is listed with its case and the step's scope. A reviewers' observable shows the ticket from `request.show`, so put what a reviewer needs there.

## See also

- [Time](../concepts/time.md), [Acceptance and seals](../concepts/acceptance-and-seals.md), [Ownership](../concepts/ownership.md)
- [Operations](../operations/index.md) for running review queues
- [Choosing maintain or commit](../programming/maintain-or-commit.md)
- [Reference](../reference/index.md) for `ctx.approval`, `ctx.maintain`, `ctx.commit`, `Decision`, `Client.approvals` and `Client.respond`
