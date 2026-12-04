"""Invoice exceptions on `mz_workflows.agents`, played by a real model: a matched invoice, a short
delivery whose email a person rejects and then approves, a change to a column the model never sees,
more goods arriving but not all, and the last goods arriving.

Whatever the model decides, the story checks that the case binds the email's invoice, vendor and
recipient, that nothing is sent while the email waits for a person, that a rejected email comes back
revised, that a change the model cannot see asks it nothing, that a reworded hold and email reach
neither the payments system nor the vendor again, and that the hold stands until a person agrees
to release it.

    MZ_WORKFLOWS_MODEL=anthropic:<model> uv run python -m examples.agents.invoices.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents import story
from examples.agents.invoices import app
from examples.harness import Demo, main, running_demo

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
    story.start()
    for record in (app.HOLDS, app.EMAILS, app.PROMPTS, app.LOG):
        record.clear()
    async with running_demo("agent_invoices", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        print("\n1. A matched invoice", flush=True)
        invoice(demo, "INV-1", "PO-1", ordered=5, received=5, billed=5)
        v = await story.drive(demo, lambda: verdict(demo, "INV-1"), what="INV-1's verdict")
        story.said(app.PROMPTS)
        story.check(v["decision"] == "approve", f"it is approved ({v['reason']!r})")
        story.check("INV-1" not in app.HOLDS and not app.EMAILS, "no hold and no email")
        shown = {s["name"]: sorted(s["input_schema"]["properties"]) for s in app.PROMPTS[0]["tools"]}
        story.check(
            shown["hold_payment"] == ["reason"] and shown["email_vendor"] == ["body"], f"the model is shown {shown}"
        )

        print("\n2. An invoice for 10 units, 6 received", flush=True)
        mark = len(app.PROMPTS)
        invoice(demo, "INV-2", "PO-2", ordered=10, received=6, billed=10)

        def email_asked() -> list:
            return [r for r in demo.client.approvals("ap") if r.name.startswith("email_vendor:INV-2:")]

        (request, *_) = await story.drive(demo, email_asked, what="the email to wait for a person")
        story.said(app.PROMPTS, mark)
        args = request.show["args"]
        story.check(
            (args["invoice_id"], args["vendor_id"], args["to"]) == ("INV-2", "V-1", "ar@acme.example"),
            "the email's invoice, vendor and recipient are the case's, not the model's",
        )
        print(f"      the email: {args['body'][:300]!r}", flush=True)
        await asyncio.sleep(3)
        story.check("INV-2" not in app.HOLDS and not app.EMAILS, "nothing is sent while the email waits for a person")
        mark = len(app.PROMPTS)
        note = "Too long. Two sentences at most, and no greeting."
        print(f"      reviewer rejects it: {note!r}", flush=True)
        demo.client.respond(request, "rejected", approver="reviewer", note=note, shown=request.show)

        def revised() -> list:
            return [r for r in demo.client.approvals("ap") if r.name == "email_vendor:INV-2:2"]

        (second,) = await story.drive(demo, revised, what="the model's revised email")
        story.said(app.PROMPTS, mark)
        shorter = second.show["args"]["body"]
        print(f"      the revised email: {shorter!r}", flush=True)
        story.check(
            len(shorter) < len(args["body"]),
            f"the model was told why and wrote a shorter email ({len(args['body'])} -> {len(shorter)} characters)",
        )
        story.check("INV-2" not in app.HOLDS and not app.EMAILS, "still nothing is sent")
        mark = len(app.PROMPTS)
        v = await story.drive(
            demo,
            lambda: emails("INV-2") and "INV-2" in app.HOLDS and verdict(demo, "INV-2"),
            approve=lambda r: r.name.startswith("email_vendor:"),
            what="the email, the hold and the verdict",
        )
        story.said(app.PROMPTS, mark)
        story.check(v["decision"] == "hold", "the verdict is hold")
        story.check(len(emails("INV-2")) == 1, "one email was sent")
        print(f"      the hold: {app.HOLDS.get('INV-2')!r}", flush=True)

        print("\n3. A column the model never sees changes", flush=True)
        before, mark = latest_run(demo, "INV-2"), len(app.PROMPTS)
        demo.sql("UPDATE ap.invoices SET clerk = 'maria' WHERE invoice_id = 'INV-2'")
        await story.drive(demo, lambda: latest_run(demo, "INV-2") > before, what="a new run of INV-2")
        await story.quiet(lambda: latest_run(demo, "INV-2"), idle=6)
        story.check(len(app.PROMPTS) == mark, "the body ran again and the model was not asked")

        print("\n4. Two more units arrive: 8 of 10", flush=True)
        mark = len(app.PROMPTS)
        demo.sql("UPDATE ap.receipts SET received_qty = 8 WHERE po_id = 'PO-2'")
        await story.drive(demo, lambda: len(app.PROMPTS) > mark, what="the model to be asked again")
        await story.quiet(lambda: len(app.PROMPTS))
        story.said(app.PROMPTS, mark)
        await asyncio.sleep(3)
        story.check(len(app.PROMPTS) > mark, f"the model was asked again ({len(app.PROMPTS) - mark} turns)")
        story.check(app.LOG == ["hold INV-2"], f"the payments system saw one hold and nothing since ({app.LOG})")
        story.check(len(emails("INV-2")) == 1, "no second email was sent")
        story.check(not email_asked(), "nobody is asked to approve an email that will not be sent")

        print("\n5. The last 2 units arrive", flush=True)
        mark = len(app.PROMPTS)
        demo.sql("UPDATE ap.receipts SET received_qty = 10 WHERE po_id = 'PO-2'")

        def release_asked() -> list:
            return [r for r in demo.client.approvals("ap") if r.name == "hold_payment:release:INV-2"]

        await story.drive(demo, release_asked, what="the release to wait for a person")
        story.said(app.PROMPTS, mark)
        await asyncio.sleep(3)
        story.check("INV-2" in app.HOLDS, "the hold stands until a person agrees to release it")
        await story.drive(
            demo, lambda: "INV-2" not in app.HOLDS, approve=lambda r: ":release:" in r.name, what="the release"
        )
        v = await story.drive(demo, lambda: verdict(demo, "INV-2"), what="the verdict")
        story.check(v["decision"] == "approve", f"the verdict is approve ({v['reason']!r})")
        story.check(app.LOG == ["hold INV-2", "release INV-2"], f"payments calls: {app.LOG}")
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
