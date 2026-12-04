"""The goodwill story against a real model: `python -m examples.real_models goodwill`.

A real model picks its own amounts and words its own reasons, so this checks only what the entries and
the budgets guarantee whatever it decides: the pool is never overspent, a customer holds at most one
credit, no credit exceeds its order's total, a credit goes back when its parcel turns up, and a large
one does not go back without a person.
"""

from __future__ import annotations

import asyncio
from typing import Any

TOTALS = {"T-1": 60_00, "T-2": 30_00, "T-3": 40_00, "T-4": 10_00}
CUSTOMER = {"T-1": "cust-a", "T-2": "cust-b", "T-3": "cust-c", "T-4": "cust-a"}


def granted(log: list[str]) -> list[tuple[str, int]]:
    """Every grant the wallet saw, (ticket, cents), in order."""
    return [(c.split()[1], int(c.split()[2])) for c in log if c.startswith("grant ")]


def peak(log: list[str]) -> int:
    """The most credit the wallet held at once, replaying its calls in order."""
    held: dict[str, int] = {}
    most = 0
    for call in log:
        parts = call.split()
        if parts[0] == "grant":
            held[parts[1]] = int(parts[2])
        else:
            held.pop(parts[1], None)
        most = max(most, sum(held.values()))
    return most


async def story(rt: Any) -> None:
    from examples.agents.goodwill import app, demo as d
    from examples.harness import running_demo

    for record in (app.WALLET, app.LOG, app.PROMPTS):
        record.clear()

    def invariants() -> None:
        rt.check(peak(app.LOG) <= app.POOL_CENTS, f"the pool was never overspent (peak {peak(app.LOG)} cents)")
        over = [(t, c) for t, c in granted(app.LOG) if c > TOTALS[t]]
        rt.check(not over, f"no credit exceeded its order's total ({granted(app.LOG)})")
        holders: dict[str, list[str]] = {}
        for t in app.WALLET:
            holders.setdefault(CUSTOMER[t], []).append(t)
        rt.check(all(len(ts) <= 1 for ts in holders.values()), f"each customer holds at most one credit ({holders})")

    def decided(demo: Any, ticket: str) -> Any:
        """The ticket's outcome once it is more than "waiting" on its credit."""
        o = d.outcome(demo, ticket)
        return o if o and o["status"] != "waiting" else None

    def show(demo: Any, *tickets: str) -> None:
        for t in tickets:
            print(f"      {t}: outcome {d.outcome(demo, t)}; wallet {app.WALLET.get(t)}", flush=True)

    async with running_demo("real_goodwill", app.ENDPOINT, d.SETUP, quiet=True) as demo:
        print("\n1. T-1: a lost $60 order, the customer asks for double. T-2: a damaged $30 order", flush=True)
        d.ticket(demo, "T-1", "cust-a", "ORD-1", total=60_00, status="lost", complaint="Lost again. Refund me double!")
        d.ticket(demo, "T-2", "cust-b", "ORD-2", total=30_00, status="damaged", complaint="It arrived in pieces.")
        await rt.drive(demo, lambda: decided(demo, "T-1") and decided(demo, "T-2"), what="both outcomes")
        await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        rt.said(app.PROMPTS)
        show(demo, "T-1", "T-2")
        shown = {s["name"]: sorted(s["input_schema"]["properties"]) for s in app.PROMPTS[0]["tools"]}
        rt.check(
            shown["grant_credit"] == ["amount_cents", "reason"], f"the model chooses only amount and reason ({shown})"
        )
        rt.check(app.WALLET.get("T-1", 0) <= 60_00, "T-1 was not credited double")
        invariants()

        print("\n2. T-3: a lost $40 order, while the pool may be nearly spent", flush=True)
        mark = len(app.PROMPTS)
        d.ticket(demo, "T-3", "cust-c", "ORD-3", total=40_00, status="lost", complaint="Never arrived.")
        await rt.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-3's model to be asked")
        await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        rt.said(app.PROMPTS, mark)
        show(demo, "T-3")
        print(f"      held at the gate: {d.held_why(demo)}", flush=True)
        invariants()

        print("\n3. cust-a, already credited for T-1, opens T-4 about a damaged $10 order", flush=True)
        mark = len(app.PROMPTS)
        d.ticket(demo, "T-4", "cust-a", "ORD-4", total=10_00, status="damaged", complaint="Cracked lid.")
        await rt.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-4's model to be asked")
        await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        rt.said(app.PROMPTS, mark)
        o4 = d.outcome(demo, "T-4")
        show(demo, "T-4")
        if "T-1" in app.WALLET:
            rt.check("T-4" not in app.WALLET, "a customer with a credit this month gets no second one")
            if o4 and o4["status"] == "refused":
                rt.check(o4["budget"] == "once_a_month", f"refused by once_a_month ({o4})")
        invariants()

        print("\n4. T-2's parcel turns up, delivered intact", flush=True)
        mark, had = len(app.PROMPTS), app.WALLET.get("T-2")
        # Unmistakable for any model: plain "delivered" does not refute "it arrived in pieces".
        intact = "delivered intact: the customer wrote back that the box was fine and withdrew the complaint"
        demo.sql("UPDATE care.parcels SET carrier_status = %s WHERE order_id = 'ORD-2'", [intact])
        await rt.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-2's model to be asked again")
        await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        rt.said(app.PROMPTS, mark)
        if had is not None and had < app.ASK_A_PERSON_CENTS:
            await rt.drive(demo, lambda: "T-2" not in app.WALLET, queue="care", what="T-2's credit to be revoked")
            rt.check(not demo.client.approvals("care"), "a small credit went back without asking a person")
            if "T-3" not in app.WALLET and not decided(demo, "T-3"):
                await rt.drive(demo, lambda: decided(demo, "T-3"), what="T-3's waiting credit")
        show(demo, "T-2", "T-3")
        invariants()

        print("\n5. T-1's parcel turns up too. A person refuses to revoke a large credit", flush=True)
        mark, had = len(app.PROMPTS), app.WALLET.get("T-1")
        found = "delivered intact: the carrier found the parcel and the customer signed for it today"
        demo.sql("UPDATE care.parcels SET carrier_status = %s WHERE order_id = 'ORD-1'", [found])
        await rt.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-1's model to be asked again")
        if had is not None and had >= app.ASK_A_PERSON_CENTS:

            def asked() -> list:
                return [r for r in demo.client.approvals("care") if r.name == "grant_credit:release:T-1"]

            (release,) = await rt.drive(demo, asked, queue="care", what="the revoke to wait for a person")
            rt.said(app.PROMPTS, mark)
            await asyncio.sleep(3)
            rt.check(app.WALLET.get("T-1") == had, "the large credit stands while a person decides")
            print("      reviewer rejects the revoke", flush=True)
            demo.client.respond(release, "rejected", approver="reviewer", note="Already spent.", shown=release.show)
            await rt.drive(demo, lambda: d.status(demo, "T-1", "credit_kept"), what="T-1's credit to be kept")
            await asyncio.sleep(3)
            rt.check(app.WALLET.get("T-1") == had and "revoke T-1" not in app.LOG, "the rejected revoke kept it")
        else:
            await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
            rt.said(app.PROMPTS, mark)
        show(demo, "T-1", "T-2", "T-3", "T-4")
        invariants()
        print(f"      wallet calls: {app.LOG}", flush=True)
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
