# Patterns

This cookbook collects complete, realistic workflows, grouped by the kind of problem they solve. It is for developers who know the basics from the [tutorial](../tutorial.md) and want to see where the reactive model makes code simpler, and how to handle the cases where it needs care.

Every recipe has the same parts: the problem, the complete code, a table of what happens when the data changes at different moments, the pitfalls, and links to the concept and reference pages behind it.

## Pick a recipe by problem

| Your problem | Recipe | What the model does for you |
|---|---|---|
| A decision must be revised when data changes while the case is in flight | [Revise a decision when data changes](revise-on-change.md) | The body reads the data, and the engine re-runs it, withdraws what it omits and undoes what already happened. You write no handler, no re-check and no compensation branch. |
| Wait until a row reaches some state, with a deadline | [Wait on a data condition](wait-for-data.md) | The read is the subscription, so there is no polling and no race between checking and starting to wait. |
| Several cases need the same piece of work done once | [Deduplicate shared work](shared-work.md) | Effects and children are identified by content, so equal work collapses into one. |
| Many cases compete for a seat, a balance, a sequence number or an allowance | [Contend for shared capacity](shared-capacity.md) | Business keys, conditional writes at the target and `Budget` decide contention where the write happens. No shared variable is needed. |
| Do something for every member of a set whose members come and go | [Fan out over a changing set](changing-membership.md) | A row starts a case and its removal ends it. What the case maintained is undone, and what it committed stays. |
| Keep an entitlement in step with a policy for months | [Track a policy with an entitlement](tracked-entitlement.md) | The body maintains what should be true. The engine grants, updates in place, revokes and grants again. The page also covers the cost of cases that never end. |
| A person must approve, and silence must not block forever | [Human approval with a timeout](human-approval.md) | The request is a read with a fixed deadline. It leaves the queue when the case stops asking. The page also shows why to decide before you maintain, and how to commit a tentative effect on confirmation. |
| A chat assistant whose model calls tools | [An agent loop with tools](agent-loop.md) | Each user message is a sealed iteration, and each reply is committed, so it is sent once. This is a poor fit for fast loops, and the page says why. |
| Fetch many pages, or fold a long sequence into a total | [Page through results with a loop](paging.md) | Each iteration is a checkpoint, so a restart repeats no page. |
| Book several things, and unwind them if one fails | [A saga with explicit undo](saga.md) | `ctx.undo()` takes back what the case booked, newest first. The row leaving takes back all of it, and `ctx.end` at departure commits all of it. |
| Tell the customer when the engine cannot tell whether a write happened | [Report an unknown effect](unknown-effects.md) | Awaiting an `unknown` effect raises `EffectUnknownError` at once, and the body reads the operator's finding as data. |
| A decision must stand once it is made, whatever the data does later | [Decisions that must not be revised](stop-reacting.md) | Steps fix what a run decided, `ctx.commit` makes an effect a fact, and `ctx.end` ends the case. The page also says how long a case reacts, and when a replay engine's default suits you better. |

## Where reacting to data helps, and where it does not

mz-agents re-runs a workflow body when data it read changes. That property is worth a lot for some workloads and nothing for others. The comparison study in `comparisons/REACTIVITY.md` sorted workloads into eight classes. The short version:

| Class | Example | What reacting buys |
|---|---|---|
| A decision revised mid-flight | A refund that must stop or be reversed when a chargeback opens | Most of the program. The change-feed routing, the handler, the re-check before acting, the withdrawal of a pending request, the compensation branch and the watch after the effect are all gone. |
| A wait on a data condition | Mail a survey once a parcel is delivered | Safety more than brevity. Reading and subscribing are one operation, so the race between them cannot happen. |
| Shared work across cases | One fraud review per customer | Nothing reactive. This is identity, and the recipe is short in any engine. |
| Fan-out whose membership changes | Hold every order while it is recalled | A route from rows to cases, and the release when a member leaves. Comparable in size to a hand-written reconcile loop. |
| An entitlement that tracks a policy | A perk while a customer is gold | The reconcile loop. Comparable in size. |
| An agent loop with fast tool turns | A chat assistant | Nothing. Each turn costs a pass through the engine. |
| A pipeline with no external reads | Paging, a saga | Nothing. The code is about as long as elsewhere. |
| A decision that must not be revised | A quote honoured at the first price read | Nothing, and reacting is the hazard. Use a step. |

Four rules come up in almost every recipe. Learn them once:

- **Maintain a picture, commit a decision.** Ask of each effect: if the reason for this goes away, should it be taken back? If yes, `ctx.maintain` it, and the engine undoes it when no run declares it and does it again when a run does. If no, `ctx.commit` it, and once sent it is a fact. A case ends when its row leaves, which undoes what it maintains, or when the body returns `ctx.end(...)`, which commits it. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **Returning withdraws, waiting holds.** Only a run that completes and is accepted withdraws what it omits. A run that waits holds everything earlier runs declared. A body that changes its mind should return. See [Ownership](../concepts/ownership.md).
- **The engine sees states, not transitions.** A value that flips and flips back before a run reads it, or inside an effect's settle window, causes nothing. If every transition matters, read an event log, one row per event. See [Reacting to change](../concepts/reacting-to-change.md).
- **A committed effect stays sent.** An undo can reverse a maintained refund. Nothing reverses a committed email. Give committed effects a settle window, and phrase them so a later revision does not make them wrong. See [Effects](../concepts/effects.md).

## The shared module

The recipes use one support-desk domain: tickets about orders, refunds through a payment provider, mail to customers, and a model that proposes remedies. The declarations they share live in one module, `support/common.py`, shown here once. `support.clients` stands for your own API clients and their exception types. `llm.parse(prompt, output)` stands for your model client: it asks the model and returns the answer validated into `output`.

```python
"""Declarations the recipes share: the support desk's views, the model that
proposes a remedy, the refund and its reversal, and customer mail."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Changes, Idempotent, NotIdempotent, Retry, action, observation, view
from support.clients import CardClosed, MailRejected, llm, mail, provider

DAY = timedelta(hours=24)


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    body: str  # Written by the customer: untrusted.


class Order(BaseModel):
    customer_id: str
    total_cents: int
    tracking_no: str | None = None


class Payment(BaseModel):
    refunded_cents: int
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int


tickets = view("support.open_tickets", key="case_id", row=Ticket)  # A row starts a case.
orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy = view("support.refund_policy", key=None, row=Policy)  # A relation of one row.


class Remedy(BaseModel):
    kind: Literal["refund", "reply_only"]
    amount_cents: int = 0
    rationale: str = ""


@observation("llm.decide", version="opus-5-5.1")
async def decide(prompt: str) -> Remedy:
    """Asks a model for a remedy. The answer is recorded per case and reused while
    the prompt is unchanged. Bump `version` when the model or its settings change."""
    return await llm.parse(prompt, Remedy)


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class RefundReceipt(BaseModel):
    refund_id: str


@action(
    "payments.reverse_refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def reverse_refund(args: Refund, idempotency_key: str) -> None:
    await provider.reverse(args.order_id, args.amount_cents, idempotency_key=idempotency_key)


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(CardClosed,),
    undo=reverse_refund,
    changes=[Changes(payments, "order_id", "refunded_cents")],
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    return await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)


class Email(BaseModel):
    ref: str  # The business object: a ticket, an order, a trip.
    purpose: str  # Which message about it. With `ref`, the business key.
    customer_id: str
    subject: str
    body: str


@action(
    "mail.send",
    key=("ref", "purpose"),
    settle=timedelta(seconds=10),
    idempotency=NotIdempotent(),
    permanent=(MailRejected,),
)
async def send_mail(args: Email, idempotency_key: str) -> None:
    """The mail server cannot deduplicate, so one (ref, purpose) is sent at most once."""
    await mail.send(args.customer_id, args.subject, args.body)


TEXT = {
    "refunded": "We refunded {amount:.2f}.",
    "declined": "We reviewed your request and cannot refund this order.",
    "reply_only": "Thanks for writing in. We looked into your order.",
    "refund_failed": "We could not issue your refund and have passed it to a specialist.",
    "chargeback": "A chargeback is open for this order, so we cannot refund it directly.",
    "checking": "We are confirming your refund with the bank and will write again shortly.",
    "refund_reversed": "Your refund was reversed after a chargeback. Reply if you want us to look again.",
}


def outcome_mail(ticket_id: str, t: Ticket, outcome: str, amount_cents: int = 0) -> Email:
    return Email(
        ref=ticket_id,
        purpose=f"outcome:{outcome}",
        customer_id=t.customer_id,
        subject="About your support request",
        body=TEXT[outcome].format(amount=amount_cents / 100),
    )
```

Each recipe ends with the `Endpoint` that serves it. In a real service you register every workflow, action, observation and view on one endpoint. An action named as another's `undo=` must be registered too. See [Programming](../programming/index.md) for how endpoints, deployment and the runtime fit together.

The settle windows above are realistic production values. A settle window is how long an effect must stay declared before the gate sends it, so a decision that flips back and forth never reaches the target. Short windows make a demo snappy, and longer ones absorb more flapping. See [Effects](../concepts/effects.md).
