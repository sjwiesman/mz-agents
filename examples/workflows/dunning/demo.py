"""Dunning, live: an invoice chased through its reminders to a suspension and then
paid, and an invoice paid after its first reminder.

    python -m examples.workflows.dunning.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.workflows.dunning import app

SETUP = """
CREATE SCHEMA billing;
CREATE TABLE billing.invoices (invoice_id text, customer_id text, amount_cents int, due_at timestamptz);
CREATE TABLE billing.payments (invoice_id text, paid_at timestamptz);
CREATE VIEW billing.unpaid_invoices AS
    SELECT i.* FROM billing.invoices i
    WHERE NOT EXISTS (SELECT 1 FROM billing.payments p WHERE p.invoice_id = i.invoice_id);
CREATE TABLE billing.dunning_policy (policy_id text, reminders interval[], suspend_after interval);
INSERT INTO billing.dunning_policy VALUES ('default', ARRAY['1 day', '3 days', '7 days']::interval[], '14 days');
"""


def sent(action: str, invoice_id: str) -> list[dict]:
    return [a for name, a in app.SENT if name == action and a["invoice_id"] == invoice_id]


def reminders(invoice_id: str) -> list[int]:
    return [a["n"] for a in sent("email.reminder", invoice_id)]


def due(demo: Demo, invoice_id: str, ago: str) -> None:
    demo.sql("UPDATE billing.invoices SET due_at = now() - %s::interval WHERE invoice_id = %s", [ago, invoice_id])


def departed(demo: Demo, invoice_id: str) -> bool:
    """Whether the invoice's case ended because its row left the cases view (the engine's `departed` view)."""
    return bool(demo.query("SELECT 1 FROM departed WHERE workflow = 'dunning' AND row_key = %s", [invoice_id]))


def pay(demo: Demo, invoice_id: str) -> None:
    demo.sql("INSERT INTO billing.payments VALUES (%s, now())", [invoice_id])


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SENT.clear()
    async with running_demo("dunning", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        # The schedule holds production days (see SETUP). The demo waits for real time once, for the first
        # reminder, and otherwise moves due dates back rather than wait days. Each state it checks lasts until
        # it moves a date again, so a busy machine only makes the demo slower.
        await story_of_inv1(demo, time_scale)
        await story_of_inv2(demo)
        assert reminders("inv-1") == [1, 2, 3]


async def story_of_inv1(demo: Demo, time_scale: float) -> None:
    seconds = max(3 / time_scale, 1.0)
    demo.say(f"\ninv-1: Acme owes $1,200; its first reminder is due in {seconds:.1f}s")
    demo.sql(
        "INSERT INTO billing.invoices VALUES ('inv-1', 'acme', 120000, now() - '1 day'::interval + %s::interval)",
        [f"{seconds:.3f} seconds"],
    )
    await demo.until(lambda: reminders("inv-1"), "inv-1's first reminder")
    assert reminders("inv-1") == [1]
    demo.say("   the timer fires a day after the due date: reminder 1")

    due(demo, "inv-1", "3 days")
    demo.say("   (the demo moves the due date back two days rather than wait)")
    await demo.until(lambda: len(reminders("inv-1")) == 2, "inv-1's second reminder")
    due(demo, "inv-1", "7 days")
    await demo.until(lambda: len(reminders("inv-1")) == 3, "inv-1's third reminder")
    assert reminders("inv-1") == [1, 2, 3] and sent("accounts.suspend", "inv-1") == []
    demo.say("   day 3: reminder 2; day 7: reminder 3; no suspension yet")

    due(demo, "inv-1", "14 days")
    await demo.until(lambda: sent("accounts.suspend", "inv-1"), "inv-1's suspension")
    await demo.until(lambda: demo.client.outcome("dunning", "inv-1") == "suspended", "inv-1's outcome")
    demo.say("   day 14: Acme's account is suspended")

    pay(demo, "inv-1")
    demo.say("   Acme pays...")
    await demo.until(lambda: sent("accounts.reinstate", "inv-1"), "inv-1's suspension to be lifted")
    await demo.until(lambda: departed(demo, "inv-1"), "inv-1's case to end")
    assert reminders("inv-1") == [1, 2, 3]
    demo.say("   ...the invoice left the unpaid view, the case ended, and the suspension was lifted.")
    demo.say("   The reminders were committed, so they stay sent.")


async def story_of_inv2(demo: Demo) -> None:
    demo.say("\ninv-2: Globex owes $300 and is already two days late")
    demo.sql("INSERT INTO billing.invoices VALUES ('inv-2', 'globex', 30000, now() - '2 days'::interval)")
    await demo.until(lambda: reminders("inv-2"), "inv-2's first reminder")
    demo.say("   reminder 1 goes out at once; reminder 2 is due tomorrow")
    pay(demo, "inv-2")
    demo.say("   Globex pays early")
    await demo.until(lambda: departed(demo, "inv-2"), "inv-2's case to end")
    assert reminders("inv-2") == [1] and sent("accounts.suspend", "inv-2") == []
    demo.say("   the case ended with the payment: no further reminders, no suspension")


if __name__ == "__main__":
    main(run)
