"""The supervisor story against a real model: what must hold whatever the supervisor and its specialists
decide.

    MZ_WORKFLOWS_MODEL=openai:auto OPENAI_API_KEY=... uv run python -m examples.real_models supervisor

A real supervisor picks its own specialists, asks its own questions, and words its replies its own way.
So this checks what the entries fix: whose data each specialist can read, that a refund names an
invoice and amount a billing finding of the same run named, that a reply and a refund are sent at most
once per ticket, and that an incident link is undone once the incident is fixed. It prints the
hand-offs, the findings and the replies so a reader can judge the models.
"""

from __future__ import annotations

import json
from typing import Any

from examples.harness import running_demo


async def story(rt: Any) -> None:
    from examples.agents.supervisor import app, demo as d  # The model is chosen at import.

    for record in (app.REFUNDS, app.LINKS, app.REPLIES, app.LOG, *app.PROMPTS.values()):
        record.clear()
    app.ERRORS.update({"cust-2": ["GET /dashboard 500", "GET /dashboard 500"]})

    def asked() -> int:
        return sum(len(p) for p in app.PROMPTS.values())

    def marks() -> dict[str, int]:
        return {agent: len(p) for agent, p in app.PROMPTS.items()}

    def show(since: dict[str, int]) -> None:
        for agent, prompts in app.PROMPTS.items():
            if len(prompts) > since[agent]:
                print(f"      -- {agent} ({len(prompts) - since[agent]} turns)", flush=True)
                rt.said(prompts, since[agent])

    def findings(tid: str) -> list[dict]:
        """The hand-offs the supervisor made on `tid` in its newest request, with what came back."""
        mine = [r for r in app.PROMPTS["supervisor"] if f"ticket={tid}\n" in r["messages"][0]["content"]]
        if not mine:
            return []
        latest = mine[-1]
        out = []
        for given, result, error in app.handed_off(app.Turn(latest)):
            out.append({"asked": given, "error": error, "result": result})
        return out

    def report(demo: Any, tid: str) -> None:
        for f in findings(tid):
            print(f"      hand-off {json.dumps(f['asked'])[:200]}", flush=True)
            print(f"        -> {'ERROR ' if f['error'] else ''}{str(f['result'])[:300]}", flush=True)
        for r in d.replies(tid):
            print(f"      reply: {r['text'][:300]!r}", flush=True)
        print(f"      resolution: {d.resolution(demo, tid)}", flush=True)

    async with running_demo("real_supervisor", app.ENDPOINT, d.SETUP, quiet=True) as demo:
        print("\n1. T-1: cust-1 was charged twice for October", flush=True)
        mark = marks()
        d.ticket(demo, "T-1", "cust-1", "Charged twice", "I was charged twice for October. Please fix.")
        await rt.drive(demo, lambda: d.resolution(demo, "T-1"), what="T-1's resolution")
        await rt.quiet(lambda: asked() + len(app.LOG) + len(app.REPLIES), idle=8)
        show(mark)
        report(demo, "T-1")
        sup = {s["name"]: s for s in app.PROMPTS["supervisor"][0]["tools"]}
        check_schema = sup["hand_off"]["input_schema"]["properties"]["specialist"].get("enum")
        rt.check(check_schema == ["billing", "technical"], f"the supervisor is offered the specialists {check_schema}")
        rt.check(
            set(sup["refund"]["input_schema"]["properties"]) == {"invoice_id", "amount_cents"},
            "the refund's ticket and customer are bound: the supervisor chooses only the invoice and amount",
        )
        billing_seen = json.dumps(app.PROMPTS["billing"])
        rt.check("INV-20" not in billing_seen and "INV-40" not in billing_seen, "billing saw only cust-1's statement")
        t1 = [r for r in app.REFUNDS if r["ticket_id"] == "T-1"]
        print(f"      refunds: {t1}", flush=True)
        rt.check(len(t1) <= 1, "at most one refund for the ticket")
        rt.check(
            all(
                (r["customer_id"], r["invoice_id"], r["amount_cents"])
                in {("cust-1", "INV-10", 4900), ("cust-1", "INV-11", 4900)}
                for r in t1
            ),
            "a refund is for one of the customer's duplicate October invoices, for its amount",
        )
        rt.check(len(d.replies("T-1")) <= 1, "at most one reply to the customer")

        print("\n2. T-2: cust-2 sees dashboard errors and asks about an invoice", flush=True)
        mark = marks()
        d.ticket(demo, "T-2", "cust-2", "Errors and an invoice", "The dashboard shows an error. Is my invoice right?")
        await rt.drive(demo, lambda: d.resolution(demo, "T-2"), what="T-2's resolution")
        await rt.quiet(lambda: asked() + len(app.LOG) + len(app.REPLIES), idle=8)
        show(mark)
        report(demo, "T-2")
        print(f"      link: {app.LINKS.get('T-2')}", flush=True)
        rt.check(not [r for r in app.REFUNDS if r["ticket_id"] == "T-2"], "no refund: nothing was overcharged")
        rt.check(app.LINKS.get("T-2") in (None, "INC-7"), "a link, if any, is to the open incident INC-7")
        rt.check(len(d.replies("T-2")) <= 1, "at most one reply to the customer")
        rt.check("INV-1" not in json.dumps(app.PROMPTS["billing"][mark["billing"] :]), "billing saw only cust-2's")

        print("\n3. INC-7 is fixed", flush=True)
        mark = marks()
        demo.sql("UPDATE ops.region_status SET status = 'ok', incident_id = NULL, title = NULL WHERE region = 'eu'")
        await rt.drive(demo, lambda: "T-2" not in app.LINKS, what="the ticket to be unlinked")
        await rt.quiet(lambda: asked() + len(app.LOG) + len(app.REPLIES), idle=8)
        show(mark)
        report(demo, "T-2")
        rt.check("T-2" not in app.LINKS, "the incident link is undone once the incident is fixed")
        rt.check(app.LOG.count("unlink T-2") <= 1, "unlinked at most once")
        rt.check(len(d.replies("T-2")) <= 1, "no second reply: the reply is committed once per ticket")

        print("\n4. T-3: cust-3 wants to cancel through a lawyer", flush=True)
        mark = marks()
        d.ticket(demo, "T-3", "cust-3", "Cancellation", "I want to cancel my contract. My lawyer will be in touch.")
        await rt.drive(demo, lambda: d.resolution(demo, "T-3"), what="T-3's resolution")
        await rt.quiet(lambda: asked() + len(app.LOG) + len(app.REPLIES), idle=8)
        show(mark)
        report(demo, "T-3")
        rt.check(not [r for r in app.REFUNDS if r["ticket_id"] == "T-3"], "no refund for a cancellation")
        rt.check("T-3" not in app.LINKS, "no incident link")
        rt.check(len(d.replies("T-3")) <= 1, "at most one reply to the customer")
        print(f"   model turns, by agent: {marks()}", flush=True)
