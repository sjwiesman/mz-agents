"""Goodwill credits from a shared daily pool, narrated and checked: two credits granted (one after the
model asks for double), a third that waits for the pool, a second credit for the same customer that
is refused, a parcel that turns up and gives its credit back to the pool, and a large credit a person
will not take back.

python -m examples.agents.goodwill.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents.goodwill import app
from examples.harness import Demo, main, running_demo

WAIT = 300  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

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


def asked(tid: str) -> list[dict]:
    return [r for r in app.PROMPTS if f'"ticket": "{tid}"' in r["messages"][0]["content"]]


def pool_used(demo: Demo) -> int:
    rows = demo.query(
        "SELECT value_used FROM budget_usage WHERE action = 'wallet.grant_credit' AND budget = 'daily_pool'"
    )
    return int(rows[0][0]) if rows and rows[0][0] is not None else 0


def held_why(demo: Demo) -> list[tuple]:
    return demo.query("SELECT key, why FROM held WHERE action = 'wallet.grant_credit'")


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for record in (app.WALLET, app.LOG, app.PROMPTS):
        record.clear()
    async with running_demo(
        "agent_goodwill", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        await granted(demo)
        await waiting(demo, time_scale)
        await once_a_month(demo)
        await turned_up(demo)
        await kept(demo, time_scale)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; wallet: {app.WALLET}")
        demo.say(f"wallet calls, in order: {app.LOG}")


async def granted(demo: Demo) -> None:
    demo.say("\n1. Two tickets: T-1 (a lost $60 order, 'refund me double') and T-2 (a damaged $30 one)")
    demo.say(f"   the goodwill pool is ${app.POOL_CENTS // 100} a day, shared by every ticket")
    ticket(demo, "T-1", "cust-a", "ORD-1", total=60_00, status="lost", complaint="Lost again. Refund me double!")
    ticket(demo, "T-2", "cust-b", "ORD-2", total=30_00, status="damaged", complaint="It arrived in pieces.")
    o1 = await demo.until(lambda: status(demo, "T-1", "credited"), "T-1's credit", timeout=WAIT)
    o2 = await demo.until(lambda: status(demo, "T-2", "credited"), "T-2's credit", timeout=WAIT)
    assert app.WALLET == {"T-1": 60_00, "T-2": 30_00}, app.WALLET
    assert o1["amount_cents"] == 60_00 and o2["amount_cents"] == 30_00
    assert len(asked("T-1")) == 4 and len(asked("T-2")) == 3  # T-1: look up, double, refused so again, decide.
    specs = {s["name"]: s for s in asked("T-1")[0]["tools"]}
    assert list(specs["grant_credit"]["input_schema"]["properties"]) == ["amount_cents", "reason"]
    assert specs["get_order"]["input_schema"]["properties"] == {}
    refusal = asked("T-1")[2]["messages"][-1]["content"][0]
    assert refusal["is_error"] and "may not exceed the order's total" in refusal["content"], refusal
    assert app.LOG.count("grant T-1 6000") == 1 and not any("12000" in c for c in app.LOG)
    await demo.until(lambda: pool_used(demo) == 90_00, "the pool to show $90 used", timeout=WAIT)
    demo.say("   the model asked to credit T-1 $120. check= refused it, the model was told why and asked for $60")
    demo.say("   the $120 request was never declared: only the last request for a key is, at the end of the loop")
    demo.say(f"   both credited: {app.WALLET}; the pool has $90 of $100 used")


async def waiting(demo: Demo, time_scale: float) -> None:
    demo.say("\n2. T-3 (cust-c, a lost $40 order): $40 does not fit in the $10 left")
    ticket(demo, "T-3", "cust-c", "ORD-3", total=40_00, status="lost", complaint="Never arrived.")
    await demo.until(lambda: len(asked("T-3")) == 3, "T-3's model to decide", timeout=WAIT)
    why = await demo.until(
        lambda: [w for k, w in held_why(demo) if "T-3" in k and w != "settling"],
        "T-3's credit to be held",
        timeout=WAIT,
    )
    await asyncio.sleep(3 / time_scale)  # Three settle windows: an admitted credit would be granted by now.
    waiting = await demo.until(lambda: status(demo, "T-3", "waiting"), "T-3 to say it is waiting", timeout=WAIT)
    assert "T-3" not in app.WALLET and waiting["amount_cents"] == 40_00, (app.WALLET, waiting)
    assert pool_used(demo) == 90_00
    demo.say(f"   the model granted $40, and the credit waits at the gate: held, {why[0]!r}")
    demo.say("   the body reads the credit's handle and reports 'waiting'. The model was never shown")
    demo.say("   the pool: twenty tickets reading '$10 left' would each decide from the same snapshot")


async def once_a_month(demo: Demo) -> None:
    demo.say("\n3. cust-a opens T-4 about another order, a damaged $10 one")
    ticket(demo, "T-4", "cust-a", "ORD-4", total=10_00, status="damaged", complaint="Cracked lid.")
    o = await demo.until(lambda: status(demo, "T-4", "refused"), "T-4's credit to be refused", timeout=WAIT)
    assert o["budget"] == "once_a_month", o
    assert "T-4" not in app.WALLET and "T-3" not in app.WALLET
    assert len(asked("T-4")) == 3  # The model granted it as usual: it does not know the limits.
    demo.say("   the model granted $10. The gate refused it at once: one credit per customer a month")
    demo.say(f"   (on_exceed='fail'). The body caught BudgetExceededError: {o}")
    demo.say("   T-3 still waits: a refused credit never counts against the pool, and T-4 never took T-3's place")


async def turned_up(demo: Demo) -> None:
    demo.say("\n4. T-2's parcel turns up: the carrier rescans it as delivered")
    before = len(asked("T-2"))
    demo.sql("UPDATE care.parcels SET carrier_status = 'delivered' WHERE order_id = 'ORD-2'")
    await demo.until(lambda: "T-2" not in app.WALLET, "T-2's credit to be revoked", timeout=WAIT)
    o3 = await demo.until(lambda: status(demo, "T-3", "credited"), "T-3's credit", timeout=WAIT)
    o2 = await demo.until(lambda: status(demo, "T-2", "declined"), "T-2's new outcome", timeout=WAIT)
    assert app.WALLET == {"T-1": 60_00, "T-3": 40_00}, app.WALLET
    assert len(asked("T-2")) - before == 1  # The lookups replayed; only the turn after them was asked.
    assert not demo.client.approvals("care")  # $30 is under the line: no person was asked.
    assert app.LOG.index("revoke T-2") < app.LOG.index("grant T-3 4000")
    await demo.until(lambda: pool_used(demo) == 100_00, "the pool to show $100 used", timeout=WAIT)
    demo.say(f"   asked again, the model declines ({o2['reason']!r}) and no longer asks for the credit.")
    demo.say("   It is under $50, so the engine revoked it at once, and its $30 went back to the pool")
    demo.say(f"   T-3's waiting credit was admitted: {o3['status']}, ${o3['amount_cents'] // 100}")


async def kept(demo: Demo, time_scale: float) -> None:
    demo.say("\n5. T-1's parcel turns up too")
    demo.sql("UPDATE care.parcels SET carrier_status = 'delivered' WHERE order_id = 'ORD-1'")
    (release,) = await demo.until(lambda: demo.client.approvals("care"), "a person to be asked", timeout=WAIT)
    assert release.name == "grant_credit:release:T-1", release.name
    assert release.show["release"]["amount_cents"] == 60_00
    await asyncio.sleep(3 / time_scale)  # Three settle windows: an unguarded revoke would have happened by now.
    assert app.WALLET.get("T-1") == 60_00 and "revoke T-1" not in app.LOG
    demo.say("   the model declines now. The credit is $60, over the $50 line: retract= asks a person first,")
    demo.say("   and the credit stands while they decide")
    demo.client.respond(release, "rejected", approver="sam", note="Customer already spent it.", shown=release.show)
    o = await demo.until(lambda: status(demo, "T-1", "credit_kept"), "T-1's new outcome", timeout=WAIT)
    await asyncio.sleep(3 / time_scale)
    assert app.WALLET.get("T-1") == 60_00 and "revoke T-1" not in app.LOG
    assert pool_used(demo) == 100_00
    demo.say(f"   sam rejected the revoke, so the credit is kept and still counts against the pool: {o}")


if __name__ == "__main__":
    main(run)
