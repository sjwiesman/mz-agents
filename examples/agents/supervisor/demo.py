"""A support supervisor with billing and technical specialists, played by a real model: a double
charge, a ticket for both specialists, the incident clearing, and a cancellation no specialist handles.

A real supervisor picks its own specialists, asks its own questions, and words its replies its own way.
So this checks what the entries fix, whatever the models decide: the specialists the supervisor is
offered, whose data each specialist can read, that a refund names an invoice and amount of the
customer's duplicate charge, that a reply and a refund are sent at most once per ticket, and that an
incident link is undone once the incident is fixed. It prints the hand-offs, the findings and the
replies so a reader can judge the models.

    MZ_WORKFLOWS_MODEL=anthropic:<model> ANTHROPIC_API_KEY=... uv run python -m examples.agents.supervisor.demo [--keep]
"""

from __future__ import annotations

import json
from typing import Any

from examples.agents import story
from examples.agents.supervisor import app
from examples.harness import Demo, main, running_demo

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


def ticket(demo: Demo, tid: str, customer: str, subject: str, body: str) -> None:
    demo.sql("INSERT INTO support.tickets VALUES (%s, %s, %s, %s, 'open')", [tid, customer, subject, body])


def resolution(demo: Demo, tid: str) -> dict | None:
    return demo.client.outcome("ticket", tid)


def replies(tid: str) -> list[dict]:
    return [r for r in app.REPLIES if r["ticket_id"] == tid]


def handed_off(request: dict[str, Any]) -> list[tuple[dict, Any, bool]]:
    """Every hand-off the supervisor made in `request`, `(input, result, is_error)` each."""
    asked: dict[str, dict] = {}
    out = []
    for m in request["messages"]:
        if not isinstance(m["content"], list):
            continue
        for b in m["content"]:
            if b.get("type") == "tool_use" and b["name"] == "hand_off":
                asked[b["id"]] = b["input"]
            elif b.get("type") == "tool_result" and b["tool_use_id"] in asked:
                out.append((asked[b["tool_use_id"]], b["content"], bool(b.get("is_error"))))
    return out


def asked() -> int:
    return sum(len(p) for p in app.PROMPTS.values())


def marks() -> dict[str, int]:
    return {agent: len(p) for agent, p in app.PROMPTS.items()}


def show(since: dict[str, int]) -> None:
    for agent, prompts in app.PROMPTS.items():
        if len(prompts) > since[agent]:
            print(f"      -- {agent} ({len(prompts) - since[agent]} turns)", flush=True)
            story.said(prompts, since[agent])


def findings(tid: str) -> list[dict]:
    """The hand-offs the supervisor made on `tid` in its newest request, with what came back."""
    mine = [r for r in app.PROMPTS["supervisor"] if f"ticket={tid}\n" in r["messages"][0]["content"]]
    if not mine:
        return []
    return [{"asked": given, "error": error, "result": result} for given, result, error in handed_off(mine[-1])]


def report(demo: Demo, tid: str) -> None:
    for f in findings(tid):
        print(f"      hand-off {json.dumps(f['asked'])[:200]}", flush=True)
        print(f"        -> {'ERROR ' if f['error'] else ''}{str(f['result'])[:300]}", flush=True)
    for r in replies(tid):
        print(f"      reply: {r['text'][:300]!r}", flush=True)
    print(f"      resolution: {resolution(demo, tid)}", flush=True)


def activity() -> int:
    """Grows with every model turn, payments or helpdesk call, and reply."""
    return asked() + len(app.LOG) + len(app.REPLIES)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    for record in (app.REFUNDS, app.LINKS, app.REPLIES, app.LOG, *app.PROMPTS.values()):
        record.clear()
    app.ERRORS.update({"cust-2": ["GET /dashboard 500", "GET /dashboard 500"]})
    async with running_demo("agent_supervisor", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        print("\n1. T-1: cust-1 was charged twice for October", flush=True)
        mark = marks()
        ticket(demo, "T-1", "cust-1", "Charged twice", "I was charged twice for October. Please fix.")
        await story.drive(demo, lambda: resolution(demo, "T-1"), what="T-1's resolution")
        await story.quiet(activity, idle=8)
        show(mark)
        report(demo, "T-1")
        sup = {s["name"]: s for s in app.PROMPTS["supervisor"][0]["tools"]}
        check_schema = sup["hand_off"]["input_schema"]["properties"]["specialist"].get("enum")
        story.check(
            check_schema == ["billing", "technical"], f"the supervisor is offered the specialists {check_schema}"
        )
        story.check(
            set(sup["refund"]["input_schema"]["properties"]) == {"invoice_id", "amount_cents"},
            "the refund's ticket and customer are bound: the supervisor chooses only the invoice and amount",
        )
        billing_seen = json.dumps(app.PROMPTS["billing"])
        story.check(
            "INV-20" not in billing_seen and "INV-40" not in billing_seen, "billing saw only cust-1's statement"
        )
        t1 = [r for r in app.REFUNDS if r["ticket_id"] == "T-1"]
        print(f"      refunds: {t1}", flush=True)
        story.check(len(t1) <= 1, "at most one refund for the ticket")
        story.check(
            all(
                (r["customer_id"], r["invoice_id"], r["amount_cents"])
                in {("cust-1", "INV-10", 4900), ("cust-1", "INV-11", 4900)}
                for r in t1
            ),
            "a refund is for one of the customer's duplicate October invoices, for its amount",
        )
        story.check(len(replies("T-1")) <= 1, "at most one reply to the customer")

        print("\n2. T-2: cust-2 sees dashboard errors and asks about an invoice", flush=True)
        mark = marks()
        ticket(demo, "T-2", "cust-2", "Errors and an invoice", "The dashboard shows an error. Is my invoice right?")
        await story.drive(demo, lambda: resolution(demo, "T-2"), what="T-2's resolution")
        await story.quiet(activity, idle=8)
        show(mark)
        report(demo, "T-2")
        print(f"      link: {app.LINKS.get('T-2')}", flush=True)
        story.check(not [r for r in app.REFUNDS if r["ticket_id"] == "T-2"], "no refund: nothing was overcharged")
        story.check(app.LINKS.get("T-2") in (None, "INC-7"), "a link, if any, is to the open incident INC-7")
        story.check(len(replies("T-2")) <= 1, "at most one reply to the customer")
        story.check("INV-1" not in json.dumps(app.PROMPTS["billing"][mark["billing"] :]), "billing saw only cust-2's")

        print("\n3. INC-7 is fixed", flush=True)
        mark = marks()
        demo.sql("UPDATE ops.region_status SET status = 'ok', incident_id = NULL, title = NULL WHERE region = 'eu'")
        await story.drive(demo, lambda: "T-2" not in app.LINKS, what="the ticket to be unlinked")
        await story.quiet(activity, idle=8)
        show(mark)
        report(demo, "T-2")
        story.check("T-2" not in app.LINKS, "the incident link is undone once the incident is fixed")
        story.check(app.LOG.count("unlink T-2") <= 1, "unlinked at most once")
        story.check(len(replies("T-2")) <= 1, "no second reply: the reply is committed once per ticket")

        print("\n4. T-3: cust-3 wants to cancel through a lawyer", flush=True)
        mark = marks()
        ticket(demo, "T-3", "cust-3", "Cancellation", "I want to cancel my contract. My lawyer will be in touch.")
        await story.drive(demo, lambda: resolution(demo, "T-3"), what="T-3's resolution")
        await story.quiet(activity, idle=8)
        show(mark)
        report(demo, "T-3")
        story.check(not [r for r in app.REFUNDS if r["ticket_id"] == "T-3"], "no refund for a cancellation")
        story.check("T-3" not in app.LINKS, "no incident link")
        story.check(len(replies("T-3")) <= 1, "at most one reply to the customer")
        print(f"   model turns, by agent: {marks()}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
