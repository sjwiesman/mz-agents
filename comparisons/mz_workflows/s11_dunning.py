"""S11. Dunning: reminders on the policy's days after the due date, a suspension on the last.

Each unpaid invoice is a case of `billing.unpaid_invoices`, the invoices with no
payment, so the payment is what ends the case: its row leaves the view. The
body sleeps to each point of the schedule, counted from the due date, and acts
there.

- Reminders are committed: each (invoice, reminder) is sent once and stays
  sent. A case whose row left declares nothing more, so reminders not yet sent
  are withdrawn.
- The suspension is maintained, so when the case ends on payment the engine
  lifts it through `undo=reinstate`.

`ctx.sleep_until` computes each deadline from data the body read, so an edited
policy or a moved due date re-runs the body and moves the deadlines. A re-run
never resends a reminder already sent.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel

from comparisons.common.services import accounts
from comparisons.mz_workflows.s1_refund import DAY, Email, send_mail
from mz_workflows import Ctx, Idempotent, Retry, Workflow, action, view


class Unpaid(BaseModel):
    customer_id: str
    amount_cents: int
    due_at: datetime


class Policy(BaseModel):
    reminder_days: list[int]
    suspend_after_days: int


class Hold(BaseModel):
    customer_id: str
    invoice_id: str


unpaid = view("billing.unpaid_invoices", key="invoice_id", row=Unpaid)
policy = view("billing.dunning_policy", key="policy_id", row=Policy)


@action("accounts.reinstate", key=("customer_id", "invoice_id"), idempotency=Idempotent(ttl=DAY))
async def reinstate(args: Hold, idempotency_key: str) -> None:
    await accounts.reinstate(args.customer_id, args.invoice_id, idempotency_key)


@action(
    "accounts.suspend",
    key=("customer_id", "invoice_id"),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=reinstate,
)
async def suspend(args: Hold, idempotency_key: str) -> None:
    await accounts.suspend(args.customer_id, args.invoice_id, idempotency_key)


wf = Workflow("s11_dunning", cases=unpaid, grace=timedelta(0))


@wf.run
async def dun(ctx: Ctx, inv: Unpaid) -> str:
    p = ctx.rows(policy)["default"]
    for n, days in enumerate(p.reminder_days, start=1):
        await ctx.sleep_until(inv.due_at + timedelta(days=days), name=f"reminder-{n}")
        ctx.commit(
            send_mail,
            Email(
                ref=ctx.key,
                purpose=f"reminder-{n}",
                customer_id=inv.customer_id,
                subject=f"Invoice {ctx.key} is overdue",
                body=f"Please pay {inv.amount_cents / 100:.2f}.",
            ),
        )
    await ctx.sleep_until(inv.due_at + timedelta(days=p.suspend_after_days), name="suspend")
    ctx.maintain(suspend, Hold(customer_id=inv.customer_id, invoice_id=ctx.key))
    return "suspended"
