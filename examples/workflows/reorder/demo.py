"""The reorder story, live: a dip orders once and the order stands, a wobble
orders nothing, a cancelled order is replaced, and a buyer edits a large one.

    python -m examples.workflows.reorder.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.harness import Demo, main, running_demo
from examples.workflows.reorder import app

SETUP = """
CREATE SCHEMA inventory;
CREATE TABLE inventory.warehouse_stock (sku text, on_hand int);
CREATE TABLE inventory.purchase_orders (po_number text, sku text, qty int, status text);
CREATE TABLE inventory.skus (sku text, supplier_id text, reorder_point int, unit_cost_cents int);
CREATE TABLE inventory.suppliers (supplier_id text, lead_time_days int, min_qty int);
CREATE TABLE inventory.sales (sku text, qty int, sold_at timestamptz);
CREATE TABLE inventory.reorder_policy (policy_id text, buyer_review_over_cents int);
CREATE VIEW inventory.inventory_position AS
    SELECT w.sku, w.on_hand, coalesce(o.qty, 0)::int AS on_order
    FROM inventory.warehouse_stock w
    LEFT JOIN (SELECT sku, sum(qty) AS qty FROM inventory.purchase_orders WHERE status = 'open' GROUP BY sku) o
        ON o.sku = w.sku;
CREATE VIEW inventory.skus_below_reorder_point AS
    SELECT p.sku, p.on_hand, p.on_order, k.reorder_point
    FROM inventory.inventory_position p JOIN inventory.skus k ON k.sku = p.sku
    WHERE p.on_hand + p.on_order < k.reorder_point;
CREATE VIEW inventory.sales_28d AS
    SELECT sku, sum(qty)::int AS units_28d FROM inventory.sales
    WHERE mz_now() <= sold_at + INTERVAL '28 days'
    GROUP BY sku;
INSERT INTO inventory.reorder_policy VALUES ('default', 500000);
INSERT INTO inventory.suppliers VALUES ('acme-ceramics', 7, 50), ('kettle-works', 14, 100);
INSERT INTO inventory.skus VALUES
    ('MUG', 'acme-ceramics', 100, 300),
    ('SAUCER', 'acme-ceramics', 50, 200),
    ('KETTLE', 'kettle-works', 300, 4000),
    ('TEAPOT', 'kettle-works', 200, 6000);
INSERT INTO inventory.warehouse_stock VALUES ('MUG', 120), ('SAUCER', 52), ('KETTLE', 310), ('TEAPOT', 205);
-- 28 days of sales, a week at a time: 10 mugs, 5 saucers, 20 kettles and 10 teapots a day.
INSERT INTO inventory.sales
    SELECT sku, per_week, now() - d * INTERVAL '1 day'
    FROM (VALUES ('MUG', 70), ('SAUCER', 35), ('KETTLE', 140), ('TEAPOT', 70)) AS s (sku, per_week),
         generate_series(1, 25, 8) AS d;
"""

WAIT = 180.0  # Each step takes a few rounds of the runtime; a loaded machine is slow to turn them.
SETTLE = app.create_po.settle  # How long an order waits at the gate before it is sent.


def ship(demo: Demo, sku: str, units: int) -> None:
    """The warehouse ships (or, negative, takes back) `units` of `sku`."""
    demo.sql("UPDATE inventory.warehouse_stock SET on_hand = on_hand - %s WHERE sku = %s", [units, sku])


def orders(sku: str) -> list[tuple[str, int]]:
    """The supplier's orders for `sku`, oldest first, as (PO number, qty)."""
    return [(number, args["qty"]) for number, args in app.ORDERS.values() if args["sku"] == sku]


def confirm(demo: Demo, sku: str) -> str:
    """The supplier's confirmation arrives by CDC: the newest order is open, and counts as on order."""
    number, qty = orders(sku)[-1]
    demo.sql("INSERT INTO inventory.purchase_orders VALUES (%s, %s, %s, 'open')", [number, sku, qty])
    return number


def below(demo: Demo, sku: str) -> bool:
    return bool(demo.query("SELECT 1 FROM inventory.skus_below_reorder_point WHERE sku = %s", [sku]))


def declared(demo: Demo, sku: str) -> bool:
    """Whether a run has declared an order for `sku`: it now waits out its settle window."""
    return bool(
        demo.query(
            "SELECT 1 FROM intents WHERE kind = 'effect' AND val ->> 'action' = 'supplier.create_po' "
            "AND val -> 'args' ->> 'sku' = %s",
            [sku],
        )
    )


def departed(demo: Demo, sku: str) -> bool:
    """Whether the runtime has seen the SKU's row leave the cases view, ending its case."""
    return bool(demo.query("SELECT 1 FROM departed WHERE workflow = 'reorder' AND row_key = %s", [sku]))


def asked(demo: Demo, sku: str) -> list:
    return [a for a in demo.client.approvals("buyers") if a.show["sku"] == sku]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.ORDERS.clear()
    app.CANCELLED.clear()
    settle = SETTLE.total_seconds() / time_scale
    async with running_demo("reorder", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. Mugs dip below their reorder point: one order, and it stands")
        ship(demo, "MUG", 30)
        demo.say("   the warehouse ships 30 mugs: 90 on hand, nothing on order, reorder point 100")
        await demo.until(lambda: orders("MUG"), "the mug order", timeout=WAIT)
        assert orders("MUG") == [("PO-1001", 120)], orders("MUG")
        demo.say(
            f"   ordered 120 from acme-ceramics after the {SETTLE.seconds}s settle window: "
            "10/day over 7+14 days is 210, less the 90 on hand"
        )
        number = confirm(demo, "MUG")
        await demo.until(lambda: not below(demo, "MUG"), "the mugs to leave the cases view", timeout=WAIT)
        await asyncio.sleep(1)
        assert app.CANCELLED == [] and orders("MUG") == [("PO-1001", 120)]
        demo.say(f"   the supplier confirms {number}: 210 in position, the case ends, and the order is not cancelled")

        demo.say("\n2. The supplier cancels the order: the dip is back, and it is a new case")
        demo.sql("UPDATE inventory.purchase_orders SET status = 'cancelled' WHERE po_number = %s", [number])
        await demo.until(lambda: len(orders("MUG")) == 2, "a fresh mug order", timeout=WAIT)
        assert orders("MUG")[1] == ("PO-1002", 120), orders("MUG")
        assert demo.client.stays("reorder", "MUG") == ["MUG", "MUG~1"]
        number = confirm(demo, "MUG")
        demo.say(f"   {number} replaces it, planned afresh by the new case")

        demo.say("\n3. The goods arrive: nothing to do")
        # Stock first, so the position never dips between the two writes.
        demo.sql("UPDATE inventory.warehouse_stock SET on_hand = on_hand + 120 WHERE sku = 'MUG'")
        demo.sql("UPDATE inventory.purchase_orders SET status = 'received' WHERE po_number = %s", [number])
        await demo.until(
            lambda: demo.query(
                "SELECT 1 FROM inventory.inventory_position WHERE sku = 'MUG' AND on_hand = 210 AND on_order = 0"
            ),
            "the receipt",
        )
        await asyncio.sleep(1)
        assert len(orders("MUG")) == 2 and not below(demo, "MUG")
        demo.say("   210 on hand, nothing on order: the SKU never dipped, so no case started")

        demo.say("\n4. Saucers wobble across their reorder point: nothing is ordered")
        ship(demo, "SAUCER", 4)
        await demo.until(lambda: declared(demo, "SAUCER"), "the saucer order to be declared", timeout=WAIT)
        ship(demo, "SAUCER", -4)
        demo.say(f"   4 saucers ship (48 < 50): an order waits out its {SETTLE.seconds}s settle window...")
        await demo.until(lambda: departed(demo, "SAUCER"), "the saucer case to end", timeout=WAIT)
        await asyncio.sleep(settle + 1)
        assert orders("SAUCER") == []
        demo.say("   ...a customer returns 4 before it is sent: the case ended and the order was withdrawn")

        demo.say("\n5. A large kettle order waits for a buyer, who edits the quantity")
        ship(demo, "KETTLE", 20)
        req = (await demo.until(lambda: asked(demo, "KETTLE"), "the buyer request", timeout=WAIT))[0]
        assert (req.show["qty"], req.show["value_cents"]) == (270, 1080000), req.show
        demo.say(f"   270 kettles is ${req.show['value_cents'] // 100}, over the $5000 limit: {req.show['reason']}")
        demo.client.respond(req, "edited", approver="bea", edited={**req.show, "qty": 200}, note="promo ends Friday")
        await demo.until(lambda: orders("KETTLE"), "the kettle order", timeout=WAIT)
        await asyncio.sleep(1)
        assert orders("KETTLE") == [("PO-1003", 200)], orders("KETTLE")
        demo.say("   the buyer cut it to 200: exactly that order was placed")

        demo.say("\n6. A teapot order waits for a buyer; a recount recovers the stock first")
        ship(demo, "TEAPOT", 10)
        req = (await demo.until(lambda: asked(demo, "TEAPOT"), "the buyer request", timeout=WAIT))[0]
        demo.say(f"   {req.show['qty']} teapots for ${req.show['value_cents'] // 100} waits in the buyers' queue")
        demo.sql("UPDATE inventory.warehouse_stock SET on_hand = on_hand + 40 WHERE sku = 'TEAPOT'")
        await demo.until(lambda: not asked(demo, "TEAPOT"), "the request to leave the queue", timeout=WAIT)
        await asyncio.sleep(1)
        assert orders("TEAPOT") == []
        demo.say("   a cycle count finds 40 more: the request left the queue, and nothing was ordered")

        demo.say(f"\norders placed: {[number for number, _ in app.ORDERS.values()]}; cancelled: {app.CANCELLED}")


if __name__ == "__main__":
    main(run)
