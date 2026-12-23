"""Send reminders on days 1, 3 and 7 and suspend on day 14 under the default policy.

Payment removes the invoice from the unpaid view. The engine releases that
invoice's hold and stops future reminders. Each committed reminder keeps its
receipt if finance changes the schedule or corrects the due date.
"""

from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Invoice(BaseModel):
    invoice_id: str
    customer_id: str
    amount_cents: int
    due_at: datetime


class Policy(BaseModel):
    reminder_days: list[int]
    suspend_after_days: int


class Reminder(BaseModel):
    invoice_id: str
    number: int
    customer_id: str
    amount_cents: int


class Suspension(BaseModel):
    invoice_id: str
    customer_id: str


app = App("dunning-1")
unpaid = app.view("billing.unpaid_invoices", "invoice_id", Invoice)
policy = app.view("billing.dunning_policy", "policy_id", Policy)


@app.action(key=lambda reminder: f"{reminder.invoice_id}/{reminder.number}")
async def send_reminder(reminder: Reminder) -> None:
    print(
        f"{reminder.invoice_id} reminder {reminder.number} for {reminder.customer_id}, "
        f"${reminder.amount_cents / 100:.2f}"
    )


@app.action(key=lambda hold: hold.invoice_id)
async def suspend(hold: Suspension) -> Suspension:
    print(f"Place a hold on {hold.customer_id} for {hold.invoice_id}")
    return hold


@suspend.undo
async def reinstate(hold: Suspension) -> None:
    print(f"Release the hold on {hold.customer_id} for {hold.invoice_id}")


@app.workflow(over=unpaid, uses=[policy], commit=[send_reminder], maintain=[suspend])
async def dun(ctx: Ctx, invoice: Invoice) -> str:
    schedule = ctx.read(policy, "default")
    if schedule is None:
        return "no policy"
    # The reminder number stays the same when finance moves its deadline.
    for number, days in enumerate(schedule.reminder_days, start=1):
        await ctx.sleep_until(invoice.due_at + timedelta(days=days))
        reminder = Reminder(
            invoice_id=invoice.invoice_id,
            number=number,
            customer_id=invoice.customer_id,
            amount_cents=invoice.amount_cents,
        )
        await ctx.commit(send_reminder, reminder)

    await ctx.sleep_until(invoice.due_at + timedelta(days=schedule.suspend_after_days))
    await ctx.maintain(suspend, Suspension(invoice_id=invoice.invoice_id, customer_id=invoice.customer_id))
    return "suspended"
