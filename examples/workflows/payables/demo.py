"""Four invoices through an OpenAI Agents SDK clerk, narrated and checked.

python -m examples.workflows.payables.demo [--keep]
"""

from __future__ import annotations

from typing import Any

from examples.harness import Demo, main, running_demo
from examples.workflows.payables import app

WAIT = 120  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA ap;
CREATE TABLE ap.open_invoices (invoice_id text, vendor_id text, po_id text, qty int, amount_cents bigint);
CREATE TABLE ap.purchase_orders (po_id text, qty int, unit_price_cents bigint);
CREATE TABLE ap.receipts (po_id text, received_qty int);
CREATE TABLE ap.vendors (vendor_id text, name text, bank_changed_days_ago int, bank_verified bool);
CREATE TABLE ap.policy (policy_id text, approval_over_cents bigint);
INSERT INTO ap.policy VALUES ('default', 2000000);
INSERT INTO ap.vendors VALUES ('V-1', 'Acme Fasteners', NULL, false), ('V-2', 'Globex Paper', 400, true),
                              ('V-9', 'Initech Logistics', 3, false);
"""


def invoice(demo: Demo, inv: str, vendor: str, po: str, qty: int, unit_cents: int, received: int) -> None:
    demo.sql("INSERT INTO ap.purchase_orders VALUES (%s, %s, %s)", [po, qty, unit_cents])
    demo.sql("INSERT INTO ap.receipts VALUES (%s, %s)", [po, received])
    demo.sql("INSERT INTO ap.open_invoices VALUES (%s, %s, %s, %s, %s)", [inv, vendor, po, qty, qty * unit_cents])


def sent(action: str, inv: str) -> list[dict]:
    return [a for name, a in app.SENT if name == action and a["invoice_id"] == inv]


def calls(inv: str, agent: str | None = None) -> int:
    return sum(1 for i, a in app.PROMPTS if i == inv and agent in (None, a))


async def outcome(demo: Demo, inv: str, decision: str) -> dict[str, Any]:
    def current() -> dict[str, Any] | None:
        out = demo.client.outcome("payables", inv)
        return out if out and out["decision"] == decision else None

    return await demo.until(current, f"{inv} to decide {decision}", WAIT)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SENT.clear()
    app.PROMPTS.clear()
    app.REGISTRY.update({"V-1": "active", "V-2": "active", "V-9": "active"})
    async with running_demo("payables", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. A clean three-way match is scheduled for payment")
        invoice(demo, "INV-1", "V-1", "PO-1", 100, 5000, received=100)
        await demo.until(lambda: sent("ap.schedule_payment", "INV-1"), "INV-1's payment", WAIT)
        assert (await outcome(demo, "INV-1", "pay"))["agent"] == "clerk"
        assert calls("INV-1") == 3  # Read everything, schedule the payment, answer.
        demo.say(f"   scheduled {sent('ap.schedule_payment', 'INV-1')} in 3 model turns")

        demo.say("\n2. A short receipt holds the invoice; the rest arriving lifts the hold")
        invoice(demo, "INV-2", "V-2", "PO-2", 40, 2500, received=25)
        await demo.until(lambda: sent("ap.hold", "INV-2") and sent("email.vendor", "INV-2"), "INV-2's hold", WAIT)
        await outcome(demo, "INV-2", "hold")
        assert calls("INV-2") == 3
        demo.say(f"   held ({sent('ap.hold', 'INV-2')[0]['reason']}) and emailed the vendor")
        demo.sql("UPDATE ap.receipts SET received_qty = 40 WHERE po_id = 'PO-2'")
        demo.say("   the warehouse posted the other 15 units...")
        await demo.until(
            lambda: sent("ap.release_hold", "INV-2") and sent("ap.schedule_payment", "INV-2"), "INV-2's release", WAIT
        )
        await outcome(demo, "INV-2", "pay")
        assert calls("INV-2") == 5  # The first turn replayed; only the two turns after the receipt were asked.
        assert len(sent("email.vendor", "INV-2")) == 1 and len(sent("ap.hold", "INV-2")) == 1
        demo.say("   ...the hold was released through undo=, the payment scheduled, and the email stays sent once")
        demo.say("   the model was asked 2 more turns: the turn that read the receipts was replayed")

        demo.say("\n3. A $50,000 payment waits for approval; approving it asks the model nothing again")
        invoice(demo, "INV-3", "V-1", "PO-3", 1000, 5000, received=1000)
        (req,) = await demo.until(lambda: demo.client.approvals("ap-approvals"), "the approval request", WAIT)
        assert req.show["tool"] == "schedule_payment" and req.show["arguments"] == {"amount_cents": 5000000}
        assert calls("INV-3") == 2 and not sent("ap.schedule_payment", "INV-3")
        demo.say(f"   the clerk asked to run {req.show['tool']}({req.show['arguments']}); 2 model turns so far")
        demo.client.respond(req, "approved", approver="maria", shown=req.show)
        await demo.until(lambda: sent("ap.schedule_payment", "INV-3"), "INV-3's payment", WAIT)
        await outcome(demo, "INV-3", "pay")
        assert calls("INV-3") == 3
        demo.say("   approved: the body re-ran from the top, both earlier turns replayed, one new turn to answer")

        demo.say("\n4. A vendor whose bank details just changed goes to the fraud desk")
        invoice(demo, "INV-4", "V-9", "PO-4", 10, 10000, received=10)
        await demo.until(
            lambda: sent("treasury.callback", "INV-4") and sent("ap.hold", "INV-4"), "the fraud desk's hold", WAIT
        )
        assert (await outcome(demo, "INV-4", "fraud_review"))["agent"] == "fraud_desk"
        assert calls("INV-4", "clerk") == 2 and calls("INV-4", "fraud_desk") == 2
        demo.say("   the clerk handed off; the fraud desk held the payment and asked treasury to call the vendor")
        demo.sql("UPDATE ap.vendors SET bank_verified = true WHERE vendor_id = 'V-9'")
        demo.say("   treasury confirmed the new bank details by phone...")
        await demo.until(
            lambda: sent("ap.release_hold", "INV-4") and sent("ap.schedule_payment", "INV-4"), "INV-4's release", WAIT
        )
        assert (await outcome(demo, "INV-4", "pay"))["agent"] == "clerk"
        assert calls("INV-4", "clerk") == 4 and calls("INV-4", "fraud_desk") == 2
        assert len(sent("treasury.callback", "INV-4")) == 1
        demo.say("   ...the clerk paid it without the fraud desk, the hold was released, the callback stays done")

        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; effects sent: {len(app.SENT)}")


if __name__ == "__main__":
    main(run)
