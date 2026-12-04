"""Late-order rescue with the model in a step, narrated and checked: a weather delay, a reclassified
parcel, a recovery, and an investigation that never finishes.

python -m examples.agents.late_orders.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents.late_orders import app
from examples.harness import Demo, main, running_demo

WAIT = 120

SETUP = """
CREATE SCHEMA shipping;
CREATE TABLE shipping.orders (order_id text, customer_id text, sku text, ship_zip text);
CREATE TABLE shipping.shipments (order_id text, customer_id text, carrier text, tracking_no text, status text);
CREATE VIEW shipping.late_orders AS
    SELECT order_id, customer_id FROM shipping.shipments WHERE status <> 'in_transit';
"""


def plan(demo: Demo, order: str) -> dict | None:
    return demo.client.outcome("late_order", order)


def results(order: str, turn: int) -> list[dict]:
    """The tool results the model was shown after its `turn`-th turn of `order`'s newest investigation."""
    asked = [r for r in app.PROMPTS if f"order={order} " in r["messages"][0]["content"]]
    return next(r for r in reversed(asked) if len(r["messages"]) == 1 + 2 * turn)["messages"][-1]["content"]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for record in (app.RESERVED, app.BOOKED, app.EMAILS, app.LOG, app.PROMPTS):
        record.clear()
    app.PARCELS.update({"T-1": "held at DEN hub, consolidated with o-9", "T-2": "held at SLC hub"})
    app.STOCK.update(
        {
            "SKU-1": [
                {"warehouse": "WH-DEN", "units": 3, "miles": 10},
                {"warehouse": "WH-SLC", "units": 2, "miles": 500},
            ],
            "SKU-odd": [{"warehouse": "WH-DEN", "units": 1, "miles": 10}],
        }
    )
    async with running_demo(
        "agent_late_orders", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        demo.sql("INSERT INTO shipping.orders VALUES ('o-1', 'cust-1', 'SKU-1', '80202')")
        demo.sql("INSERT INTO shipping.orders VALUES ('o-9', 'cust-9', 'SKU-secret', '10001')")
        demo.sql("INSERT INTO shipping.orders VALUES ('o-2', 'cust-2', 'SKU-odd', '84101')")
        await weather(demo)
        await damaged(demo)
        await recovered(demo)
        await endless(demo, time_scale)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; warehouse calls, in order: {app.LOG}")


async def weather(demo: Demo) -> None:
    demo.say("\n1. o-1's parcel is held at the Denver hub by weather")
    demo.sql("INSERT INTO shipping.shipments VALUES ('o-1', 'cust-1', 'ups', 'T-1', 'weather_delay')")
    await demo.until(lambda: app.BOOKED and app.EMAILS, "the booking and the email", timeout=WAIT)
    p = await demo.until(lambda: plan(demo, "o-1"), "o-1's plan", timeout=WAIT)
    assert p["kind"] == "reship" and p["warehouse"] == "WH-SLC", p
    assert {("o-1", "WH-SLC")} == app.RESERVED and {("o-1", "WH-SLC", "air-2day")} == app.BOOKED
    assert len(app.PROMPTS) == 5  # Track, look up, find stock, quote, then email and plan in one turn.
    specs = {s["name"]: s for s in app.PROMPTS[0]["tools"]}
    assert specs["track_parcel"]["input_schema"]["properties"] == {}
    assert list(specs["quote"]["input_schema"]["properties"]) == ["warehouse"]
    other, mine = results("o-1", 2)
    assert other["content"] == "no such row" and "SKU-1" in mine["content"], (other, mine)
    assert "SKU-secret" not in str(app.PROMPTS)
    demo.say(f"   the model's plan: {p['summary']}")
    demo.say("   the scan mentioned o-9, another customer's order, and the model looked it up: 'no such row'.")
    demo.say("   Read(orders, where={'customer_id': ...}) shows a model one customer's orders")
    demo.say(f"   the model emailed the customer ({app.EMAILS[0]['text']!r})")
    demo.say("   the body reserved stock and booked the shipment from the plan: the model asked for neither")


async def damaged(demo: Demo) -> None:
    demo.say("\n2. The carrier reclassifies the parcel as damaged")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE shipping.shipments SET status = 'damaged' WHERE order_id = 'o-1'")
    await demo.until(lambda: {("o-1", "WH-DEN", "ground-1day")} == app.BOOKED, "the Denver booking", timeout=WAIT)
    await demo.until(lambda: {("o-1", "WH-DEN")} == app.RESERVED, "the Denver reservation", timeout=WAIT)
    assert len(app.PROMPTS) - prompts == 5 and len(app.EMAILS) == 1
    p = await demo.until(lambda: (o := plan(demo, "o-1")) and o["warehouse"] == "WH-DEN" and o, "the new plan")
    demo.say("   another delay is another step, so the model investigated again and planned from Denver,")
    demo.say(f"   the nearest warehouse: {p['summary']}")
    demo.say("   the body's reservation and booking moved with the plan; the email was not sent again")


async def recovered(demo: Demo) -> None:
    demo.say("\n3. The parcel turns up and is on its way")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE shipping.shipments SET status = 'in_transit' WHERE order_id = 'o-1'")
    await demo.until(
        lambda: not app.RESERVED and not app.BOOKED, "the reservation and booking to be undone", timeout=WAIT
    )
    assert len(app.PROMPTS) == prompts and len(app.EMAILS) == 1
    demo.say("   the order is no longer late: its case ended, and the engine released the stock and cancelled")
    demo.say("   the booking. No model was asked. The email stays sent")


async def endless(demo: Demo, time_scale: float) -> None:
    demo.say("\n4. o-2's SKU makes the model quote warehouse after warehouse and never plan")
    prompts = len(app.PROMPTS)
    demo.sql("INSERT INTO shipping.shipments VALUES ('o-2', 'cust-2', 'fedex', 'T-2', 'weather_delay')")
    p = await demo.until(lambda: plan(demo, "o-2"), "o-2's plan", timeout=WAIT)
    assert p == app.GAVE_UP.model_dump(), p
    assert len(app.PROMPTS) - prompts == app.MAX_TURNS
    refused = results("o-2", 4)[0]
    assert refused["is_error"] and "not one of our warehouses" in refused["content"], refused
    await asyncio.sleep(3 / time_scale)  # Three settle windows: anything declared would be sent by now.
    assert not app.RESERVED and not app.BOOKED and len(app.EMAILS) == 1
    assert demo.client.describe("late_order", "o-2").status == "live"
    demo.say(f"   after {app.MAX_TURNS} turns run_agent returned the fallback plan: {p['summary']!r}")
    demo.say("   each made-up warehouse was refused by the quote function, and the model was told why")
    demo.say("   nothing was declared, and the case is live, not failed. The step is fixed: the model is")
    demo.say("   not asked again for this delay")


if __name__ == "__main__":
    main(run)
