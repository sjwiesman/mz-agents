"""Dunning: chasing an unpaid invoice, and suspending the account while it stays unpaid.

    day 1, 3, 7  ->  reminder (commit)
    day 14       ->  suspension (maintain)
    paid         ->  the row leaves: the suspension is lifted, the reminders stay sent

Each unpaid invoice is a case. `billing.unpaid_invoices` holds an invoice until
its payment arrives, so paying is what ends the case: the row leaves the cases
view. The body reads a timer for each point of the dunning schedule, counted
from the invoice's due date, and acts on those that have fired. No model is
involved: the same engine runs plain business logic.

For each effect, ask: if the reason for this goes away, should it be taken back?

- **Reminders: no, commit.** A reminder is a decision at a moment. Paying does not
  unsend the reminders already sent. Paying does withdraw the reminders not yet
  sent: a case whose row left declares nothing more, so paying early stops the
  schedule.
- **Suspension: yes, maintain.** The account is suspended because the invoice is
  unpaid. When the payment arrives the row leaves the view, the case ends, and
  the engine lifts the suspension with `undo=reinstate`. Nobody writes the code
  that remembers to reinstate a paying customer.

The body never waits. It reads each timer's `fired`, which records the timer
and lets the run finish: the engine runs the body again when the timer fires. A
run that awaited the suspension's timer would hold the suspension while it
waited, so a policy change that moved the deadline out would leave the account
suspended. Here every run finishes, and a run that finds the deadline not yet
passed stops declaring the suspension, which the engine lifts.

The schedule is the `billing.dunning_policy` row, intervals finance can edit.
`sleep_until` computes each deadline from data, so a changed due date or
schedule moves the deadlines; a re-run never re-sends a reminder already sent,
because a commit is never sent twice for its (action, business key).

Serve it with `mz-agents serve examples.dunning.app:ENDPOINT`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, NotIdempotent, Retry, Workflow, action, view


class Invoice(BaseModel):
    customer_id: str
    amount_cents: int
    due_at: datetime


class Policy(BaseModel):
    reminders: list[timedelta]  # After the due date: 1, 3 and 7 days in production.
    suspend_after: timedelta  # 14 days in production.


class Reminder(BaseModel):
    invoice_id: str
    n: int  # Which reminder: 1, 2, 3.
    customer_id: str
    amount_cents: int


class Suspension(BaseModel):
    customer_id: str
    invoice_id: str


unpaid = view("billing.unpaid_invoices", key="invoice_id", row=Invoice)
policy = view("billing.dunning_policy", key="policy_id", row=Policy)

wf = Workflow("dunning", cases=unpaid, grace=timedelta(0))

# Stand-ins for the mailer and the account service, so the demo can inspect what was done.
SENT: list[tuple[str, dict]] = []  # (action, args), in the order they ran.

DAY = timedelta(days=1)


@action("email.reminder", key=("invoice_id", "n"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_reminder(args: Reminder, idempotency_key: str) -> None:
    SENT.append(("email.reminder", args.model_dump()))


@action(
    "accounts.reinstate",
    key=("customer_id", "invoice_id"),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def reinstate(args: Suspension, idempotency_key: str) -> None:
    SENT.append(("accounts.reinstate", args.model_dump()))


@action(
    "accounts.suspend",
    key=("customer_id", "invoice_id"),  # One hold per unpaid invoice; the account is suspended while any holds.
    settle=timedelta(seconds=2),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=reinstate,
)
async def suspend(args: Suspension, idempotency_key: str) -> None:
    SENT.append(("accounts.suspend", args.model_dump()))


@wf.run
async def dun(ctx: Ctx, inv: Invoice) -> str:
    p = ctx.rows(policy)["default"]
    for n, after in enumerate(p.reminders, start=1):
        if ctx.sleep_until(inv.due_at + after, name=f"reminder-{n}").fired:
            ctx.commit(
                send_reminder,
                Reminder(invoice_id=ctx.key, n=n, customer_id=inv.customer_id, amount_cents=inv.amount_cents),
            )
    if ctx.sleep_until(inv.due_at + p.suspend_after, name="suspend").fired:
        ctx.maintain(suspend, Suspension(customer_id=inv.customer_id, invoice_id=ctx.key))
        return "suspended"
    return "dunning"


ENDPOINT = Endpoint(
    [wf],
    actions=[send_reminder, suspend, reinstate],
    views=[unpaid, policy],
    code_version="dunning-1",
)
