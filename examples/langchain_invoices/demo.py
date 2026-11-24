"""Invoice exceptions with a LangChain agent, narrated and checked: a matched invoice, a short
delivery held and the vendor emailed after approval, a re-run that asks the model nothing, the
missing goods arriving and releasing the hold, and the same story with the agent in one tool.

python -m examples.langchain_invoices.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.langchain_invoices import app

WAIT = 120  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA ap;
CREATE TABLE ap.invoices (invoice_id text, vendor_id text, po_id text, qty int, amount_cents int, clerk text,
                          lane text, status text);
CREATE TABLE ap.purchase_orders (po_id text, qty int, unit_price_cents int);
CREATE TABLE ap.receipts (po_id text, received_qty int);
CREATE VIEW ap.open_invoices AS
    SELECT invoice_id, vendor_id, po_id, qty, amount_cents, clerk FROM ap.invoices
    WHERE status = 'open' AND lane = 'bridge';
CREATE VIEW ap.open_invoices_coarse AS
    SELECT invoice_id, vendor_id, po_id, qty, amount_cents, clerk FROM ap.invoices
    WHERE status = 'open' AND lane = 'coarse';
"""


def invoice(demo: Demo, inv: str, po: str, *, ordered: int, received: int, billed: int, lane: str = "bridge") -> None:
    demo.sql("INSERT INTO ap.purchase_orders VALUES (%s, %s, 1250)", [po, ordered])
    demo.sql("INSERT INTO ap.receipts VALUES (%s, %s)", [po, received])
    demo.sql(
        "INSERT INTO ap.invoices VALUES (%s, 'V-1', %s, %s, %s, NULL, %s, 'open')",
        [inv, po, billed, billed * 1250, lane],
    )


def latest_run(demo: Demo, workflow: str, inv: str) -> int:
    return demo.query(
        "SELECT coalesce(max(version), 0) FROM runs WHERE workflow = %s AND case_id = %s", [workflow, inv]
    )[0][0]


def verdict(demo: Demo, workflow: str, inv: str) -> dict | None:
    return demo.client.outcome(workflow, inv)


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
        await coarse(demo)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; holds left: {sorted(app.HOLDS)}")


async def matched(demo: Demo) -> None:
    demo.say("\n1. INV-1 bills for 5 units, and 5 arrived")
    invoice(demo, "INV-1", "PO-1", ordered=5, received=5, billed=5)
    v = await demo.until(lambda: verdict(demo, "invoice_review", "INV-1"), "the verdict on INV-1", timeout=WAIT)
    assert v["decision"] == "approve", v
    assert len(app.PROMPTS) == 2 and "INV-1" not in app.HOLDS  # Look up, then decide.
    demo.say(f"   approved in 2 model turns: {v['reason']}")


async def short(demo: Demo) -> None:
    demo.say("\n2. INV-2 bills for 10 units, but only 6 arrived")
    before = len(app.PROMPTS)
    invoice(demo, "INV-2", "PO-2", ordered=10, received=6, billed=10)
    req = await demo.until(lambda: demo.client.approvals("ap"), "the email to wait for a person", timeout=WAIT)
    await demo.until(lambda: "INV-2" in app.HOLDS, "the payment hold", timeout=WAIT)
    asks = req[0].show["action_requests"]
    assert [a["name"] for a in asks] == ["email_vendor"] and not app.EMAILS
    demo.say(f"   the agent held payment ({app.HOLDS['INV-2']!r}) and wants to email the vendor;")
    demo.say("   LangChain's HumanInTheLoopMiddleware interrupt is an approval request in the 'ap' queue")
    demo.client.respond(req[0], "approved", approver="maria", shown=req[0].show)
    await demo.until(lambda: emails("INV-2"), "the vendor email", timeout=WAIT)
    v = await demo.until(lambda: verdict(demo, "invoice_review", "INV-2"), "the verdict on INV-2", timeout=WAIT)
    assert v["decision"] == "hold", v
    assert len(app.PROMPTS) - before == 4  # Look up, hold, email, verdict.
    demo.say(f"   maria approved: emailed {emails('INV-2')[0]['to']}; 4 model turns, each recorded")


async def replay(demo: Demo) -> None:
    demo.say("\n3. Maria takes INV-2 as its clerk: the body runs again from the top")
    before, prompts = latest_run(demo, "invoice_review", "INV-2"), len(app.PROMPTS)
    demo.sql("UPDATE ap.invoices SET clerk = 'maria' WHERE invoice_id = 'INV-2'")
    await demo.until(lambda: latest_run(demo, "invoice_review", "INV-2") > before, "a new run of INV-2", timeout=WAIT)
    await demo.until(lambda: verdict(demo, "invoice_review", "INV-2"), "INV-2's run to finish", timeout=WAIT)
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
        lambda: (o := verdict(demo, "invoice_review", "INV-2")) and o["decision"] == "approve" and o,
        "the new verdict",
        timeout=WAIT,
    )
    assert len(app.PROMPTS) - prompts == 1  # The lookups replayed; only the turn after them was asked.
    assert len(emails("INV-2")) == 1
    demo.say(f"   the receipts read changed, so the model was asked once, from that turn: {v['reason']}")
    demo.say("   the agent stopped calling hold_payment, so the hold was released by its undo;")
    demo.say("   the email to the vendor stays sent")


async def coarse(demo: Demo) -> None:
    demo.say("\n5. The same agent inside one tool: INV-3 bills for 8 units, and 3 arrived")
    prompts = len(app.PROMPTS)
    invoice(demo, "INV-3", "PO-3", ordered=8, received=3, billed=8, lane="coarse")
    v = await demo.until(lambda: verdict(demo, "invoice_review_coarse", "INV-3"), "the verdict on INV-3", timeout=WAIT)
    assert v["decision"] == "hold" and "INV-3" in app.HOLDS and len(emails("INV-3")) == 1
    assert len(app.PROMPTS) - prompts == 4
    demo.say("   held and emailed from inside the tool: no settle window, no gate, nobody asked to approve")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE ap.receipts SET received_qty = 8 WHERE po_id = 'PO-3'")
    v = await demo.until(
        lambda: (o := verdict(demo, "invoice_review_coarse", "INV-3")) and o["decision"] == "approve" and o,
        "the new verdict",
        timeout=WAIT,
    )
    assert len(app.PROMPTS) - prompts == 2  # The whole agent again, its vendor lookup included.
    assert "INV-3" in app.HOLDS
    demo.say("   the goods arrived: the tool's arguments changed, so the whole agent ran again (2 turns),")
    demo.say(f"   and it approved, but the hold it placed is still there: {app.HOLDS['INV-3']!r}")


if __name__ == "__main__":
    main(run)
