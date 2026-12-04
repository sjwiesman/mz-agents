"""Invoice exceptions with a LangChain agent, narrated and checked: a matched invoice, a short
delivery held and the vendor emailed after approval, a re-run that asks the model nothing, and the
missing goods arriving and releasing the hold.

python -m examples.workflows.langchain_invoices.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.workflows.langchain_invoices import app

WAIT = 120  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA ap;
CREATE TABLE ap.invoices (invoice_id text, vendor_id text, po_id text, qty int, amount_cents int, clerk text,
                          status text);
CREATE TABLE ap.purchase_orders (po_id text, qty int, unit_price_cents int);
CREATE TABLE ap.receipts (po_id text, received_qty int);
CREATE VIEW ap.open_invoices AS
    SELECT invoice_id, vendor_id, po_id, qty, amount_cents, clerk FROM ap.invoices
    WHERE status = 'open';
"""


def invoice(demo: Demo, inv: str, po: str, *, ordered: int, received: int, billed: int) -> None:
    demo.sql("INSERT INTO ap.purchase_orders VALUES (%s, %s, 1250)", [po, ordered])
    demo.sql("INSERT INTO ap.receipts VALUES (%s, %s)", [po, received])
    demo.sql("INSERT INTO ap.invoices VALUES (%s, 'V-1', %s, %s, %s, NULL, 'open')", [inv, po, billed, billed * 1250])


def latest_run(demo: Demo, inv: str) -> int:
    return demo.query(
        "SELECT coalesce(max(version), 0) FROM runs WHERE workflow = 'invoice_review' AND case_id = %s", [inv]
    )[0][0]


def verdict(demo: Demo, inv: str) -> dict | None:
    return demo.client.outcome("invoice_review", inv)


def emails(inv: str) -> list[dict]:
    return [e for e in app.EMAILS if e["invoice_id"] == inv]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.HOLDS.clear()
    app.EMAILS.clear()
    app.PROMPTS.clear()
    async with running_demo(
        "langchain_invoices", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        await matched(demo)
        await short(demo)
        await replay(demo)
        await arrived(demo)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; holds left: {sorted(app.HOLDS)}")


async def matched(demo: Demo) -> None:
    demo.say("\n1. INV-1 bills for 5 units, and 5 arrived")
    invoice(demo, "INV-1", "PO-1", ordered=5, received=5, billed=5)
    v = await demo.until(lambda: verdict(demo, "INV-1"), "the verdict on INV-1", timeout=WAIT)
    assert v["decision"] == "approve", v
    assert len(app.PROMPTS) == 2 and "INV-1" not in app.HOLDS  # Look up, then decide.
    demo.say(f"   approved in 2 model turns: {v['reason']}")


async def short(demo: Demo) -> None:
    demo.say("\n2. INV-2 bills for 10 units, but only 6 arrived")
    before = len(app.PROMPTS)
    invoice(demo, "INV-2", "PO-2", ordered=10, received=6, billed=10)
    req = await demo.until(lambda: demo.client.approvals("ap"), "the email to wait for a person", timeout=WAIT)
    await demo.until(lambda: "INV-2" in app.HOLDS, "the payment hold", timeout=WAIT)
    assert [r.show["tool"] for r in req] == ["email_vendor"] and not app.EMAILS
    demo.say(f"   the agent held payment ({app.HOLDS['INV-2']!r}) and wants to email the vendor;")
    demo.say("   LangChain's HumanInTheLoopMiddleware interrupt is an approval request in the 'ap' queue")
    demo.client.respond(req[0], "approved", approver="maria", shown=req[0].show)
    await demo.until(lambda: emails("INV-2"), "the vendor email", timeout=WAIT)
    v = await demo.until(lambda: verdict(demo, "INV-2"), "the verdict on INV-2", timeout=WAIT)
    assert v["decision"] == "hold", v
    assert len(app.PROMPTS) - before == 4  # Look up, hold, email, verdict.
    demo.say(f"   maria approved: emailed {emails('INV-2')[0]['to']}; 4 model turns, each recorded")


async def replay(demo: Demo) -> None:
    demo.say("\n3. Maria takes INV-2 as its clerk: the body runs again from the top")
    before, prompts = latest_run(demo, "INV-2"), len(app.PROMPTS)
    demo.sql("UPDATE ap.invoices SET clerk = 'maria' WHERE invoice_id = 'INV-2'")
    await demo.until(lambda: latest_run(demo, "INV-2") > before, "a new run of INV-2", timeout=WAIT)
    await demo.until(lambda: verdict(demo, "INV-2"), "INV-2's run to finish", timeout=WAIT)
    assert len(app.PROMPTS) == prompts, "a replay asked the model"
    assert "INV-2" in app.HOLDS and len(emails("INV-2")) == 1
    demo.say("   the agent replayed every turn from the record: no model call, no new approval,")
    demo.say("   the hold stays and the email is not sent again")


async def arrived(demo: Demo) -> None:
    demo.say("\n4. The missing 4 units arrive")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE ap.receipts SET received_qty = 10 WHERE po_id = 'PO-2'")
    await demo.until(lambda: "INV-2" not in app.HOLDS, "the hold to be released", timeout=WAIT)
    v = await demo.until(
        lambda: (o := verdict(demo, "INV-2")) and o["decision"] == "approve" and o,
        "the new verdict",
        timeout=WAIT,
    )
    assert len(app.PROMPTS) - prompts == 1  # The lookups replayed; only the turn after them was asked.
    assert len(emails("INV-2")) == 1
    demo.say(f"   the receipts read changed, so the model was asked once, from that turn: {v['reason']}")
    demo.say("   the agent stopped calling hold_payment, so the hold was released by its undo;")
    demo.say("   the email to the vendor stays sent")


if __name__ == "__main__":
    main(run)
