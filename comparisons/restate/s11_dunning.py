"""S11. Dunning: reminders on the policy's days after the due date, a suspension on the last.

Restate cannot observe a table, so Debezium topics of `invoices` and
`invoice_payments` are subscribed to two feed services
(https://docs.restate.dev/services/invocation/kafka). An invoice insert starts
the `Dunning` workflow keyed by invoice_id. A payment insert calls its shared
`mark_paid` handler, which resolves the durable promise `paid`. The workflow
races each deadline, a durable sleep computed from `ctx.time()`, against that
promise. After suspending it waits for the payment, then reinstates the account
by hand.

    restate subscriptions create kafka://cdc/pg.public.invoices service://InvoiceFeed/created
    restate subscriptions create kafka://cdc/pg.public.invoice_payments service://InvoicePaymentFeed/received

The policy and the due date are read once, when the workflow starts: an edited
schedule or a moved due date does not reach invoices already waiting.
"""

from __future__ import annotations

from datetime import timedelta

import restate
from restate import Context, WorkflowContext, WorkflowSharedContext

from comparisons.common.services import DueInvoice, accounts, db, mail

DAY = 24 * 60 * 60  # Seconds.

dunning = restate.Workflow("Dunning")


async def paid_before(ctx: WorkflowContext, deadline: float) -> bool:
    """Waits until `deadline`, or until the invoice is paid. True if it was paid first."""
    now = await ctx.time()
    match await restate.select(
        paid=ctx.promise("paid", type_hint=bool).value(),
        due=ctx.sleep(timedelta(seconds=max(0.0, deadline - now))),
    ):
        case ["paid", _]:
            return True
        case _:
            return False


@dunning.main()
async def run(ctx: WorkflowContext, inv: DueInvoice) -> str:
    policy = await ctx.run_typed("policy", db.dunning_policy)
    for n, days in enumerate(policy.reminder_days, start=1):
        if await paid_before(ctx, inv.due_at + days * DAY):
            return "paid"
        await ctx.run_typed(
            f"reminder-{n}",
            mail.send,
            to_customer_id=inv.customer_id,
            subject=f"Invoice {inv.invoice_id} is overdue",
            body=f"Please pay {inv.amount_cents / 100:.2f}.",
        )
    if await paid_before(ctx, inv.due_at + policy.suspend_after_days * DAY):
        return "paid"
    await ctx.run_typed(
        "suspend",
        accounts.suspend,
        customer_id=inv.customer_id,
        invoice_id=inv.invoice_id,
        idempotency_key=f"suspend:{inv.invoice_id}",
    )
    await ctx.promise("paid", type_hint=bool).value()  # Suspended until the payment arrives.
    await ctx.run_typed(
        "reinstate",
        accounts.reinstate,
        customer_id=inv.customer_id,
        invoice_id=inv.invoice_id,
        idempotency_key=f"reinstate:{inv.invoice_id}",
    )
    return "reinstated"


@dunning.handler()
async def mark_paid(ctx: WorkflowSharedContext) -> None:
    await ctx.promise("paid", type_hint=bool).resolve(True)


invoice_feed = restate.Service("InvoiceFeed")


@invoice_feed.handler()
async def created(ctx: Context, event: dict) -> None:
    """Debezium's event for an `invoices` row. Only inserts start dunning."""
    if event["op"] != "c":
        return
    row = event["after"]
    inv = DueInvoice(row["invoice_id"], row["customer_id"], row["amount_cents"], row["due_at"] / 1_000_000)
    ctx.workflow_send(run, key=inv.invoice_id, arg=inv)


invoice_payment_feed = restate.Service("InvoicePaymentFeed")


@invoice_payment_feed.handler()
async def received(ctx: Context, event: dict) -> None:
    # Not confirmed by the docs: what a shared handler does on a workflow whose run has not started,
    # which happens if the payment topic is consumed before the invoice topic.
    if event["op"] == "c":
        ctx.workflow_send(mark_paid, key=event["after"]["invoice_id"], arg=None)
