"""Invoice exceptions on `mz_workflows.agents`, narrated and checked: a matched invoice, a short delivery
whose email a person rejects and then approves, a replay that asks the model nothing, a partial
delivery that changes the model's wording and nothing else, and the last goods arriving, with a
person agreeing to release the hold.

python -m examples.agents.invoices.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents.invoices import app
from examples.harness import Demo, main, running_demo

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
    app.LOG.clear()
    async with running_demo(
        "agent_invoices", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        await matched(demo)
        await short(demo, time_scale)
        await replay(demo)
        await partial(demo, time_scale)
        await arrived(demo, time_scale)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; holds left: {sorted(app.HOLDS)}")
        demo.say(f"payments calls, in order: {app.LOG}")


async def matched(demo: Demo) -> None:
    demo.say("\n1. INV-1 bills for 5 units, and 5 arrived")
    invoice(demo, "INV-1", "PO-1", ordered=5, received=5, billed=5)
    v = await demo.until(lambda: verdict(demo, "INV-1"), "the verdict on INV-1", timeout=WAIT)
    assert v["decision"] == "approve", v
    assert len(app.PROMPTS) == 2 and "INV-1" not in app.HOLDS  # Look up, then decide.
    spec = {s["name"]: s for s in app.PROMPTS[0]["tools"]}
    assert list(spec["hold_payment"]["input_schema"]["properties"]) == ["reason"]
    assert list(spec["email_vendor"]["input_schema"]["properties"]) == ["body"]
    demo.say(f"   approved in 2 model turns: {v['reason']}")
    demo.say("   the model was shown hold_payment(reason) and email_vendor(body): the case binds the rest")


async def short(demo: Demo, time_scale: float) -> None:
    demo.say("\n2. INV-2 bills for 10 units, but only 6 arrived")
    before = len(app.PROMPTS)
    invoice(demo, "INV-2", "PO-2", ordered=10, received=6, billed=10)
    (first,) = await demo.until(lambda: demo.client.approvals("ap"), "the email to wait for a person", timeout=WAIT)
    assert first.name.startswith("email_vendor:INV-2:") and first.show["chosen_by_model"] == ["body"]
    assert first.show["args"]["to"] == "ar@acme.example"
    await asyncio.sleep(3 / time_scale)  # Three settle windows: a hold declared mid-loop would be placed by now.
    assert "INV-2" not in app.HOLDS and not app.EMAILS
    demo.say("   the model asked for a hold and an email. The email waits for a person in the 'ap' queue,")
    demo.say("   and the hold is not placed yet: nothing is declared while the model is still deciding")
    demo.say(f"   maria reads {first.show['detail']['body']!r} and rejects it")
    demo.client.respond(first, "rejected", approver="maria", note="Too blunt. State the quantities.", shown=first.show)

    def revised() -> list:
        # A revised email is other material, so it is another request with another name.
        return [
            r for r in demo.client.approvals("ap") if r.name.startswith("email_vendor:INV-2:") and r.name != first.name
        ]

    (second,) = await demo.until(revised, "the model's revised email", timeout=WAIT)
    assert "We received 6 of the 10" in second.show["detail"]["body"]
    demo.say(f"   the model was told, and asks again: {second.show['detail']['body']!r}")
    demo.client.respond(second, "approved", approver="maria", shown=second.show)
    await demo.until(lambda: emails("INV-2") and "INV-2" in app.HOLDS, "the email and the hold", timeout=WAIT)
    v = await demo.until(lambda: verdict(demo, "INV-2"), "the verdict on INV-2", timeout=WAIT)
    assert v["decision"] == "hold", v
    assert len(emails("INV-2")) == 1 and "We received 6" in emails("INV-2")[0]["body"]
    assert len(app.PROMPTS) - before == 5  # Look up, hold, email, email again, verdict.
    demo.say(f"   maria approved: emailed {emails('INV-2')[0]['to']}, and held payment ({app.HOLDS['INV-2']!r})")


async def replay(demo: Demo) -> None:
    demo.say("\n3. Maria takes INV-2 as its clerk: the body runs again from the top")
    before, prompts = latest_run(demo, "INV-2"), len(app.PROMPTS)
    demo.sql("UPDATE ap.invoices SET clerk = 'maria' WHERE invoice_id = 'INV-2'")
    await demo.until(lambda: latest_run(demo, "INV-2") > before, "a new run of INV-2", timeout=WAIT)
    await demo.until(lambda: verdict(demo, "INV-2"), "INV-2's run to finish", timeout=WAIT)
    assert len(app.PROMPTS) == prompts, "a replay asked the model"
    assert "INV-2" in app.HOLDS and len(emails("INV-2")) == 1 and not demo.client.approvals("ap")
    demo.say("   every turn replayed from the record: no model call, no new approval,")
    demo.say("   the hold stays and the email is not sent again")


async def partial(demo: Demo, time_scale: float) -> None:
    demo.say("\n4. Two more units arrive: 8 of 10")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE ap.receipts SET received_qty = 8 WHERE po_id = 'PO-2'")
    v = await demo.until(
        lambda: (o := verdict(demo, "INV-2")) and "received 8" in o["reason"] and o, "the new verdict", timeout=WAIT
    )
    await asyncio.sleep(3 / time_scale)  # Three settle windows: anything newly declared would be sent by now.
    # The lookups replayed. Hold, email, email again and verdict were asked: the new wording of the email
    # is the same email, so it reads maria's first answer, the rejection, and the model revises once more,
    # which reads her approval. Nobody is asked.
    assert len(app.PROMPTS) - prompts == 4
    assert app.LOG == ["hold INV-2"] and app.HOLDS["INV-2"] == "billed 10 units, received 6"
    assert len(emails("INV-2")) == 1 and not demo.client.approvals("ap")
    assert not demo.query("SELECT 1 FROM notices WHERE case_id = 'INV-2'")
    demo.say(f"   the model was asked again from the turn that saw the receipts: {v['reason']!r}")
    demo.say("   it asked for the hold again with that new reason, and wrote the email anew. Both are the")
    demo.say("   effects that already happened: the reason and the body are detail=, not identity.")
    demo.say("   An answer binds to the email, not its wording: the new wording read maria's rejection, the")
    demo.say("   model revised once more, and that read her approval.")
    demo.say("   Nothing reached the payments system or the vendor, nobody was asked, no notice was recorded")


async def arrived(demo: Demo, time_scale: float) -> None:
    demo.say("\n5. The last 2 units arrive")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE ap.receipts SET received_qty = 10 WHERE po_id = 'PO-2'")
    (release,) = await demo.until(lambda: demo.client.approvals("ap"), "the release to wait for a person", timeout=WAIT)
    assert release.name == "hold_payment:release:INV-2", release.name
    assert release.show == {"tool": "hold_payment", "release": {"invoice_id": "INV-2", "reason": app.HOLDS["INV-2"]}}
    await asyncio.sleep(3 / time_scale)  # Three settle windows: an unguarded release would have happened by now.
    assert "INV-2" in app.HOLDS and app.LOG.count("release INV-2") == 0
    demo.say("   the model now approves the invoice and no longer asks for the hold. The hold has retract='ap':")
    demo.say("   it stands until a person agrees to release it")
    demo.client.respond(release, "approved", approver="maria", shown=release.show)
    await demo.until(lambda: "INV-2" not in app.HOLDS, "the hold to be released", timeout=WAIT)
    v = await demo.until(
        lambda: (o := verdict(demo, "INV-2")) and o["decision"] == "approve" and o,
        "the new verdict",
        timeout=WAIT,
    )
    assert len(app.PROMPTS) - prompts == 1  # The lookups replayed; only the turn after them was asked.
    assert len(emails("INV-2")) == 1
    demo.say(f"   asked once, the model approves: {v['reason']}")
    demo.say("   maria approved, so the engine released the hold. The email stays sent")


if __name__ == "__main__":
    main(run)
