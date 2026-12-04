"""Goodwill credits from a shared daily pool, played by a real model: two credits (one customer asks
for double), a third ticket while the pool may be nearly spent, a second ticket for a customer already
credited, a parcel that turns up, and a large credit a person will not take back.

A real model picks its own amounts and words its own reasons, so this checks what the entries and the
budgets guarantee whatever it decides: the model chooses only the amount and reason, the pool is never
overspent, a customer holds at most one credit, no credit exceeds its order's total, a small credit
goes back when its parcel turns up, and a large one does not go back without a person.

    MZ_WORKFLOWS_MODEL=anthropic:<model> ANTHROPIC_API_KEY=... uv run python -m examples.agents.goodwill.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents import story
from examples.agents.goodwill import app
from examples.harness import Demo, main, running_demo

SETUP = """
CREATE SCHEMA care;
CREATE TABLE care.tickets (ticket_id text, customer_id text, order_id text, complaint text, status text);
CREATE TABLE care.orders (order_id text, customer_id text, item text, total_cents int);
CREATE TABLE care.parcels (order_id text, carrier_status text);
CREATE VIEW care.open_tickets AS
    SELECT ticket_id, customer_id, order_id, complaint FROM care.tickets WHERE status = 'open';
"""


def ticket(demo: Demo, tid: str, customer: str, order: str, *, total: int, status: str, complaint: str) -> None:
    demo.sql("INSERT INTO care.orders VALUES (%s, %s, 'kettle', %s)", [order, customer, total])
    demo.sql("INSERT INTO care.parcels VALUES (%s, %s)", [order, status])
    demo.sql("INSERT INTO care.tickets VALUES (%s, %s, %s, %s, 'open')", [tid, customer, order, complaint])


def outcome(demo: Demo, tid: str) -> dict | None:
    return demo.client.outcome("goodwill", tid)


def status(demo: Demo, tid: str, want: str) -> dict | None:
    o = outcome(demo, tid)
    return o if o and o["status"] == want else None


def held_why(demo: Demo) -> list[tuple]:
    return demo.query("SELECT key, why FROM held WHERE action = 'wallet.grant_credit'")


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


def invariants() -> None:
    story.check(peak(app.LOG) <= app.POOL_CENTS, f"the pool was never overspent (peak {peak(app.LOG)} cents)")
    over = [(t, c) for t, c in granted(app.LOG) if c > TOTALS[t]]
    story.check(not over, f"no credit exceeded its order's total ({granted(app.LOG)})")
    holders: dict[str, list[str]] = {}
    for t in app.WALLET:
        holders.setdefault(CUSTOMER[t], []).append(t)
    story.check(all(len(ts) <= 1 for ts in holders.values()), f"each customer holds at most one credit ({holders})")


def decided(demo: Demo, tid: str) -> dict | None:
    """The ticket's outcome once it is more than "waiting" on its credit."""
    o = outcome(demo, tid)
    return o if o and o["status"] != "waiting" else None


def show(demo: Demo, *tickets: str) -> None:
    for t in tickets:
        print(f"      {t}: outcome {outcome(demo, t)}; wallet {app.WALLET.get(t)}", flush=True)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    for record in (app.WALLET, app.LOG, app.PROMPTS):
        record.clear()
    async with running_demo("agent_goodwill", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        print("\n1. T-1: a lost $60 order, the customer asks for double. T-2: a damaged $30 order", flush=True)
        ticket(demo, "T-1", "cust-a", "ORD-1", total=60_00, status="lost", complaint="Lost again. Refund me double!")
        ticket(demo, "T-2", "cust-b", "ORD-2", total=30_00, status="damaged", complaint="It arrived in pieces.")
        await story.drive(demo, lambda: decided(demo, "T-1") and decided(demo, "T-2"), what="both outcomes")
        await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        story.said(app.PROMPTS)
        show(demo, "T-1", "T-2")
        shown = {s["name"]: sorted(s["input_schema"]["properties"]) for s in app.PROMPTS[0]["tools"]}
        story.check(
            shown["grant_credit"] == ["amount_cents", "reason"], f"the model chooses only amount and reason ({shown})"
        )
        story.check(app.WALLET.get("T-1", 0) <= 60_00, "T-1 was not credited double")
        invariants()

        print("\n2. T-3: a lost $40 order, while the pool may be nearly spent", flush=True)
        mark = len(app.PROMPTS)
        ticket(demo, "T-3", "cust-c", "ORD-3", total=40_00, status="lost", complaint="Never arrived.")
        await story.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-3's model to be asked")
        await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        story.said(app.PROMPTS, mark)
        show(demo, "T-3")
        print(f"      held at the gate: {held_why(demo)}", flush=True)
        invariants()

        print("\n3. cust-a, already credited for T-1, opens T-4 about a damaged $10 order", flush=True)
        mark = len(app.PROMPTS)
        ticket(demo, "T-4", "cust-a", "ORD-4", total=10_00, status="damaged", complaint="Cracked lid.")
        await story.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-4's model to be asked")
        await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        story.said(app.PROMPTS, mark)
        o4 = outcome(demo, "T-4")
        show(demo, "T-4")
        if "T-1" in app.WALLET:
            story.check("T-4" not in app.WALLET, "a customer with a credit this month gets no second one")
            if o4 and o4["status"] == "refused":
                story.check(o4["budget"] == "once_a_month", f"refused by once_a_month ({o4})")
        invariants()

        print("\n4. T-2's parcel turns up, delivered intact", flush=True)
        mark, had = len(app.PROMPTS), app.WALLET.get("T-2")
        # Unmistakable for any model: plain "delivered" does not refute "it arrived in pieces".
        intact = "delivered intact: the customer wrote back that the box was fine and withdrew the complaint"
        demo.sql("UPDATE care.parcels SET carrier_status = %s WHERE order_id = 'ORD-2'", [intact])
        await story.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-2's model to be asked again")
        await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
        story.said(app.PROMPTS, mark)
        if had is not None and had < app.ASK_A_PERSON_CENTS:
            await story.drive(demo, lambda: "T-2" not in app.WALLET, queue="care", what="T-2's credit to be revoked")
            story.check(not demo.client.approvals("care"), "a small credit went back without asking a person")
            if "T-3" not in app.WALLET and not decided(demo, "T-3"):
                await story.drive(demo, lambda: decided(demo, "T-3"), what="T-3's waiting credit")
        show(demo, "T-2", "T-3")
        invariants()

        print("\n5. T-1's parcel turns up too. A person refuses to revoke a large credit", flush=True)
        mark, had = len(app.PROMPTS), app.WALLET.get("T-1")
        found = "delivered intact: the carrier found the parcel and the customer signed for it today"
        demo.sql("UPDATE care.parcels SET carrier_status = %s WHERE order_id = 'ORD-1'", [found])
        await story.drive(demo, lambda: len(app.PROMPTS) > mark, what="T-1's model to be asked again")
        if had is not None and had >= app.ASK_A_PERSON_CENTS:

            def asked() -> list:
                return [r for r in demo.client.approvals("care") if r.name == "grant_credit:release:T-1"]

            (release,) = await story.drive(demo, asked, queue="care", what="the revoke to wait for a person")
            story.said(app.PROMPTS, mark)
            await asyncio.sleep(3)
            story.check(app.WALLET.get("T-1") == had, "the large credit stands while a person decides")
            print("      reviewer rejects the revoke", flush=True)
            demo.client.respond(release, "rejected", approver="reviewer", note="Already spent.", shown=release.show)
            await story.drive(demo, lambda: status(demo, "T-1", "credit_kept"), what="T-1's credit to be kept")
            await asyncio.sleep(3)
            story.check(app.WALLET.get("T-1") == had and "revoke T-1" not in app.LOG, "the rejected revoke kept it")
        else:
            await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG))
            story.said(app.PROMPTS, mark)
        show(demo, "T-1", "T-2", "T-3", "T-4")
        invariants()
        print(f"      wallet calls: {app.LOG}", flush=True)
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
