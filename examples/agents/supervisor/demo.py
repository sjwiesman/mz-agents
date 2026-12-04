"""A support supervisor with billing and technical specialists, narrated and checked: a double charge,
a ticket for both specialists at once, a retitled incident that asks one specialist again and nobody
else, the incident clearing, a hand-off to a specialist that does not exist, and a specialist that
never finishes.

python -m examples.agents.supervisor.demo [--keep]
"""

from __future__ import annotations

import json

from examples.agents.supervisor import app
from examples.harness import Demo, main, running_demo

WAIT = 300  # Seconds. Generous: a shared, busy Materialize can take minutes to admit or undo effects.

SETUP = """
CREATE SCHEMA support;
CREATE SCHEMA billing;
CREATE SCHEMA ops;
CREATE TABLE support.tickets (ticket_id text, customer_id text, subject text, body text, status text);
CREATE TABLE support.accounts (customer_id text, region text);
CREATE TABLE billing.invoices (invoice_id text, customer_id text, period text, amount_cents int, status text);
CREATE TABLE ops.region_status (region text, status text, incident_id text, title text);
CREATE VIEW support.open_tickets AS
    SELECT ticket_id, customer_id, subject, body FROM support.tickets WHERE status = 'open';
CREATE VIEW billing.statements AS
    SELECT customer_id,
           jsonb_agg(jsonb_build_object('invoice_id', invoice_id, 'period', period,
                                        'amount_cents', amount_cents, 'status', status) ORDER BY invoice_id)
               AS invoices
    FROM billing.invoices GROUP BY customer_id;
INSERT INTO support.accounts VALUES ('cust-1', 'us'), ('cust-2', 'eu'), ('cust-3', 'us'), ('cust-4', 'us');
INSERT INTO ops.region_status VALUES ('us', 'ok', NULL, NULL),
    ('eu', 'degraded', 'INC-7', 'EU dashboard returns 500s');
INSERT INTO billing.invoices VALUES
    ('INV-10', 'cust-1', '2026-10', 4900, 'paid'),
    ('INV-11', 'cust-1', '2026-10', 4900, 'paid'),
    ('INV-20', 'cust-2', '2026-10', 9900, 'paid'),
    ('INV-40', 'cust-4', '2026-10', 4900, 'disputed');
"""


def turns(agent: str) -> int:
    return len(app.PROMPTS[agent])


def paid() -> dict[str, int]:
    return {agent: turns(agent) for agent in app.PROMPTS}


def spent(before: dict[str, int]) -> dict[str, int]:
    """Model turns paid for since `before`, by agent."""
    return {agent: turns(agent) - n for agent, n in before.items()}


def ticket(demo: Demo, tid: str, customer: str, subject: str, body: str) -> None:
    demo.sql("INSERT INTO support.tickets VALUES (%s, %s, %s, %s, 'open')", [tid, customer, subject, body])


def resolution(demo: Demo, tid: str) -> dict | None:
    return demo.client.outcome("ticket", tid)


def latest_run(demo: Demo, tid: str) -> int:
    return demo.query("SELECT coalesce(max(version), 0) FROM runs WHERE workflow = 'ticket' AND case_id = %s", [tid])[
        0
    ][0]


def done_after(demo: Demo, tid: str, version: int) -> bool:
    return bool(
        demo.query(
            "SELECT 1 FROM runs WHERE workflow = 'ticket' AND case_id = %s AND version > %s AND status = 'done'",
            [tid, version],
        )
    )


def replies(tid: str) -> list[dict]:
    return [r for r in app.REPLIES if r["ticket_id"] == tid]


def results(agent: str, brief_has: str, turn: int) -> list[dict]:
    """The tool results `agent` was shown after its `turn`-th turn, in its newest loop whose brief holds
    `brief_has`."""
    asked = [r for r in app.PROMPTS[agent] if brief_has in r["messages"][0]["content"]]
    return next(r for r in reversed(asked) if len(r["messages"]) == 1 + 2 * turn)["messages"][-1]["content"]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for record in (app.REFUNDS, app.LINKS, app.REPLIES, app.LOG, *app.PROMPTS.values()):
        record.clear()
    app.ERRORS.update({"cust-2": ["GET /dashboard 500", "GET /dashboard 500"]})
    async with running_demo(
        "agent_supervisor", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        await double_charge(demo)
        await both(demo)
        await retitled(demo)
        await cleared(demo)
        await no_such_specialist(demo)
        await endless(demo)
        demo.say(f"\nmodel turns paid for, by agent: {paid()}")
        demo.say(f"payments and helpdesk calls, in order: {app.LOG}")


async def double_charge(demo: Demo) -> None:
    demo.say("\n1. T-1: cust-1 was charged twice for October")
    before = paid()
    ticket(demo, "T-1", "cust-1", "Charged twice", "I was charged twice for October. Please fix.")
    r = await demo.until(lambda: resolution(demo, "T-1"), "T-1's resolution", timeout=WAIT)
    await demo.until(lambda: app.REFUNDS and replies("T-1"), "the refund and the reply", timeout=WAIT)
    assert r["status"] == "resolved" and r["consulted"] == ["billing"], r
    assert app.REFUNDS == [{"ticket_id": "T-1", "customer_id": "cust-1", "invoice_id": "INV-11", "amount_cents": 4900}]
    # Supervisor: hand off, then act and answer. Billing: read, an invalid finding, a valid one.
    assert spent(before) == {"supervisor": 2, "billing": 3, "technical": 0}, spent(before)
    sup = {s["name"]: s for s in app.PROMPTS["supervisor"][0]["tools"]}
    assert set(sup) == {"hand_off", "refund", "link_incident", "reply_to_customer", "final_result"}, set(sup)
    assert sup["hand_off"]["input_schema"]["properties"]["specialist"]["enum"] == ["billing", "technical"]
    assert set(sup["refund"]["input_schema"]["properties"]) == {"invoice_id", "amount_cents"}
    billing = {s["name"] for s in app.PROMPTS["billing"][0]["tools"]}
    assert billing == {"statement", "final_result"}, billing
    (statement,) = results("billing", "charged correctly", 1)
    assert "INV-11" in statement["content"] and "INV-20" not in statement["content"]
    (invalid,) = results("billing", "charged correctly", 2)
    assert invalid["is_error"] and "refund_cents" in invalid["content"], invalid
    demo.say("   the supervisor was shown hand_off(specialist: billing|technical, question), refund,")
    demo.say("   link_incident and reply_to_customer. It handed the ticket to billing")
    demo.say("   the billing specialist was shown only its customer's statement. Its first finding gave the refund")
    demo.say(f"   as words and was refused ({invalid['content']!r}); it corrected it")
    demo.say(f"   the supervisor refunded INV-11 and replied: {replies('T-1')[0]['text']!r}")
    demo.say(f"   model turns: {spent(before)}")


async def both(demo: Demo) -> None:
    demo.say("\n2. T-2: cust-2 sees dashboard errors and asks about an invoice")
    before = paid()
    ticket(demo, "T-2", "cust-2", "Errors and an invoice", "The dashboard shows an error. Is my invoice right?")
    r = await demo.until(lambda: resolution(demo, "T-2"), "T-2's resolution", timeout=WAIT)
    await demo.until(lambda: app.LINKS.get("T-2") == "INC-7" and replies("T-2"), "the link and the reply", timeout=WAIT)
    assert r["status"] == "waiting_on_incident" and sorted(r["consulted"]) == ["billing", "technical"], r
    assert spent(before) == {"supervisor": 2, "billing": 2, "technical": 2}, spent(before)
    first = [b for b in app.PROMPTS["supervisor"][-1]["messages"][1]["content"] if b["type"] == "tool_use"]
    assert [b["input"]["specialist"] for b in first] == ["billing", "technical"]
    tech = {s["name"] for s in app.PROMPTS["technical"][0]["tools"]}
    assert tech == {"region_status", "error_log", "final_result"}, tech
    assert len(app.REFUNDS) == 1
    demo.say("   the supervisor consulted both specialists in one turn. Each ran its own loop with its own tools:")
    demo.say("   billing found nothing wrong; technical found incident INC-7 in the customer's region")
    demo.say("   the supervisor linked the ticket to INC-7 (maintained) and replied. No refund")


async def retitled(demo: Demo) -> None:
    demo.say("\n3. The status page retitles INC-7")
    before, version = paid(), latest_run(demo, "T-2")
    demo.sql("UPDATE ops.region_status SET title = 'EU dashboard 500s: fix rolling out' WHERE region = 'eu'")
    await demo.until(lambda: turns("technical") > before["technical"], "the technical specialist", timeout=WAIT)
    await demo.until(lambda: done_after(demo, "T-2", version), "T-2's run to finish", timeout=WAIT)
    assert spent(before) == {"supervisor": 0, "billing": 0, "technical": 1}, spent(before)
    assert app.LINKS == {"T-2": "INC-7"} and len(replies("T-2")) == 1
    demo.say("   only the technical specialist read the status page, so only it was asked again, from the turn")
    demo.say("   that saw it. Its finding came back the same, so the supervisor's next request was the same as")
    demo.say("   recorded: the supervisor and the billing specialist were not asked. Model turns: 1")


async def cleared(demo: Demo) -> None:
    demo.say("\n4. INC-7 is fixed")
    before = paid()
    demo.sql("UPDATE ops.region_status SET status = 'ok', incident_id = NULL, title = NULL WHERE region = 'eu'")
    await demo.until(lambda: "T-2" not in app.LINKS, "the ticket to be unlinked", timeout=WAIT)
    r = await demo.until(
        lambda: (o := resolution(demo, "T-2")) and o["status"] == "resolved" and o, "T-2 resolved", timeout=WAIT
    )
    assert spent(before) == {"supervisor": 1, "billing": 0, "technical": 1}, spent(before)
    assert app.LOG.count("unlink T-2") == 1 and len(replies("T-2")) == 1
    demo.say("   the technical specialist was asked again and found no incident. Its finding changed, so the")
    demo.say("   supervisor was asked again from the turn that read it, and no longer asked for the link:")
    demo.say("   the engine unlinked the ticket. The billing specialist was not asked. The reply was committed")
    demo.say(f"   and stays as sent. Resolution: {r['summary']!r}")


async def no_such_specialist(demo: Demo) -> None:
    demo.say("\n5. T-3: cust-3 wants to cancel through a lawyer")
    before = paid()
    ticket(demo, "T-3", "cust-3", "Cancellation", "I want to cancel my contract. My lawyer will be in touch.")
    r = await demo.until(lambda: resolution(demo, "T-3"), "T-3's resolution", timeout=WAIT)
    await demo.until(lambda: replies("T-3"), "the reply", timeout=WAIT)
    assert r["status"] == "needs_human" and r["consulted"] == [], r
    assert spent(before) == {"supervisor": 2, "billing": 0, "technical": 0}, spent(before)
    (refused,) = results("supervisor", "ticket=T-3", 1)
    assert refused["is_error"] and "'billing' or 'technical'" in refused["content"], refused
    demo.say("   the supervisor handed the ticket to a 'legal' specialist, which does not exist. It was told")
    demo.say(f"   {refused['content']!r}")
    demo.say("   and answered needs_human, with a reply saying a person will follow up. No specialist was paid for")


async def endless(demo: Demo) -> None:
    demo.say("\n6. T-4: cust-4 asks about a disputed invoice, and the billing specialist never reports")
    before = paid()
    ticket(demo, "T-4", "cust-4", "Invoice", "Why is my October invoice disputed?")
    r = await demo.until(lambda: resolution(demo, "T-4"), "T-4's resolution", timeout=WAIT)
    await demo.until(lambda: replies("T-4"), "the reply", timeout=WAIT)
    assert spent(before) == {"supervisor": 2, "billing": app.SPECIALIST_TURNS, "technical": 0}, spent(before)
    assert r["status"] == "needs_human" and r["consulted"] == ["billing"], r
    (finding,) = results("supervisor", "ticket=T-4", 1)
    assert json.loads(finding["content"])["kind"] == "unresolved", finding
    assert len(app.REFUNDS) == 1 and demo.client.describe("ticket", "T-4").status == "live"
    demo.say(f"   after {app.SPECIALIST_TURNS} turns the specialist's loop returned its fallback finding,")
    demo.say(f"   {app.BILLING_GAVE_UP.summary!r}, and the supervisor read it like any other finding:")
    demo.say("   it escalated to a person. No refund; the case is live, not failed")


if __name__ == "__main__":
    main(run)
