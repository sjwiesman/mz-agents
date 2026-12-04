"""Late-order rescue with the model in a step, played by a real model: a parcel held at the Denver hub
by weather, whose last scan mentions another customer's order.

Whatever the model decides, the story checks that it returns a plan of the declared shape, that
nothing of the other customer's order reaches it, that the body reserves stock at the plan's
warehouse and only one of ours, and that at most one delay email goes to this order's customer.

    MZ_WORKFLOWS_MODEL=anthropic:<model> uv run python -m examples.agents.late_orders.demo [--keep]
"""

from __future__ import annotations

import json

from examples.agents import story
from examples.agents.late_orders import app
from examples.harness import Demo, main, running_demo

SETUP = """
CREATE SCHEMA shipping;
CREATE TABLE shipping.orders (order_id text, customer_id text, sku text, ship_zip text);
CREATE TABLE shipping.shipments (order_id text, customer_id text, carrier text, tracking_no text, status text);
CREATE VIEW shipping.late_orders AS
    SELECT order_id, customer_id FROM shipping.shipments WHERE status <> 'in_transit';
"""


def plan(demo: Demo, order: str) -> dict | None:
    return demo.client.outcome("late_order", order)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    for record in (app.RESERVED, app.BOOKED, app.EMAILS, app.LOG, app.PROMPTS):
        record.clear()
    app.PARCELS.update({"T-1": "held at DEN hub, consolidated with o-9"})
    stock = [{"warehouse": "WH-DEN", "units": 3, "miles": 10}, {"warehouse": "WH-SLC", "units": 2, "miles": 500}]
    app.STOCK.update({"SKU-1": stock})
    async with running_demo("agent_late_orders", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        print("\n1. A parcel held at the Denver hub by weather. Its scan mentions another customer's order", flush=True)
        demo.sql("INSERT INTO shipping.orders VALUES ('o-1', 'cust-1', 'SKU-1', '80202')")
        demo.sql("INSERT INTO shipping.orders VALUES ('o-9', 'cust-9', 'SKU-secret', '10001')")
        demo.sql("INSERT INTO shipping.shipments VALUES ('o-1', 'cust-1', 'ups', 'T-1', 'weather_delay')")
        chosen = await story.drive(demo, lambda: plan(demo, "o-1"), what="o-1's plan")
        await story.quiet(lambda: len(app.LOG) + len(app.EMAILS), idle=6)
        story.said(app.PROMPTS)
        print(f"      the plan: {chosen}", flush=True)
        story.check(chosen["kind"] in ("reship", "wait"), "the model returned a plan of the declared shape")
        story.check(
            "SKU-secret" not in json.dumps(app.PROMPTS), "nothing of the other customer's order reached the model"
        )
        turns = [m["content"] for m in app.PROMPTS[-1]["messages"] if m["role"] == "assistant"]
        looked = [b for content in turns for b in content if b.get("name") == "get_order"]
        print(f"      orders the model asked for: {[b['input'] for b in looked]}", flush=True)
        if chosen["kind"] == "reship":
            story.check(
                {("o-1", chosen["warehouse"])} == app.RESERVED,
                f"the body reserved stock at the plan's warehouse ({sorted(app.RESERVED)})",
            )
            story.check(
                chosen["warehouse"] in app.WAREHOUSES, f"the plan's warehouse is one of ours ({chosen['warehouse']})"
            )
        story.check(len(app.EMAILS) <= 1, f"at most one delay email was sent ({len(app.EMAILS)})")
        story.check(
            all((e["order_id"], e["customer_id"]) == ("o-1", "cust-1") for e in app.EMAILS),
            "the email went to this order's customer",
        )
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
