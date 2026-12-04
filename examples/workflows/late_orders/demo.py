"""Late-order rescue, live: a storm, a revised ETA, a crushed parcel, a dispatch,
and a parcel that recovers on its own.

    python -m examples.workflows.late_orders.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.harness import Demo, main, running_demo
from examples.workflows.late_orders import app

WAIT = 180  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA shipping;
CREATE TABLE shipping.orders (order_id text, customer_id text, sku text, ship_zip text, promised_by timestamptz);
CREATE TABLE shipping.shipments (order_id text, carrier text, tracking_no text, status text, eta_estimate timestamptz);
CREATE TABLE shipping.dispatches (order_id text, warehouse text);
CREATE VIEW shipping.late_orders AS
    SELECT o.order_id, o.customer_id, o.promised_by
    FROM shipping.orders o JOIN shipping.shipments s ON s.order_id = o.order_id
    WHERE s.status <> 'delivered' AND s.eta_estimate > o.promised_by;
INSERT INTO shipping.orders VALUES
    ('o-1', 'cust-1', 'KETTLE-2', '80202', '2026-11-27 00:00+00'),
    ('o-2', 'cust-2', 'KETTLE-2', '80202', '2026-11-27 00:00+00');
INSERT INTO shipping.shipments VALUES
    ('o-1', 'UPS', '1Z-001', 'in_transit', '2026-11-25 00:00+00'),
    ('o-2', 'UPS', '1Z-002', 'in_transit', '2026-11-25 00:00+00');
"""


def carrier_says(demo: Demo, order: str, status: str, eta: str) -> None:
    demo.sql("UPDATE shipping.shipments SET status = %s, eta_estimate = %s WHERE order_id = %s", [status, eta, order])


def runs(demo: Demo, order: str) -> int:
    return demo.query("SELECT count(*) FROM runs WHERE workflow = 'late_order' AND case_id = %s", [order])[0][0]


def caught_up(demo: Demo, order: str) -> bool:
    """Whether the case's latest run saw every outcome of its effects: confirming an effect re-runs the body,
    which reads the effect's outcome, so count runs only once that run has happened."""
    rows = demo.query(
        "SELECT (SELECT max(read_at) FROM runs WHERE workflow = 'late_order' AND case_id = %s)"
        " >= (SELECT max(at) FROM outbox WHERE workflow = 'late_order' AND args->>'order_id' = %s)",
        [order, order],
    )
    return bool(rows[0][0])


def emails(order: str) -> list[dict]:
    return [e for e in app.EMAILS if e["order_id"] == order]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for world in (app.PARCELS, app.STOCK, app.NOTES):
        world.clear()
    for log in (app.RESERVED, app.BOOKED, app.EMAILS, app.LOG, app.PROMPTS):
        log.clear()
    app.PARCELS.update({"1Z-001": "held at DEN hub (winter storm)", "1Z-002": "held at DEN hub (winter storm)"})
    app.STOCK["KETTLE-2"] = [
        {"warehouse": "WH-DEN", "units": 4, "miles": 12},
        {"warehouse": "WH-SLC", "units": 9, "miles": 520},
    ]
    async with running_demo("late_orders", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        await storm(demo)
        await eta_noise(demo, time_scale)
        await damaged(demo)
        await dispatched(demo)
        await recovered(demo)


async def storm(demo: Demo) -> None:
    demo.say("\na. A winter storm holds o-1 (promised Nov 27) at the Denver hub")
    carrier_says(demo, "o-1", "weather_delay", "2026-11-30 00:00+00")
    await demo.until(
        lambda: ("o-1", "WH-SLC", "air-2day") in app.BOOKED and emails("o-1"), "the reship and the email", timeout=WAIT
    )
    assert {("o-1", "WH-SLC")} == app.RESERVED, app.RESERVED
    assert len(app.PROMPTS) == 4  # track, stock, quote, plan
    assert app.NOTES["o-1"] == "parcel stuck at DEN: reship from WH-SLC air-2day"
    demo.say("   the model tracked the parcel, found stock, skipped Denver (snowed in), quoted Salt Lake City:")
    demo.say(f"   {len(app.PROMPTS)} model turns; reserved and booked from WH-SLC; note: {app.NOTES['o-1']!r}")
    demo.say(f"   emailed the customer: {emails('o-1')[0]['text']!r}")


async def eta_noise(demo: Demo, time_scale: float) -> None:
    demo.say("\nb. The carrier revises o-1's ETA estimate, again and again")
    await demo.until(lambda: caught_up(demo, "o-1"), "o-1 to see its effects confirmed", timeout=WAIT)
    before, prompts = runs(demo, "o-1"), len(app.PROMPTS)
    for eta in ("2026-11-29 06:00+00", "2026-11-30 18:00+00", "2026-12-01 09:00+00"):
        demo.sql("UPDATE shipping.shipments SET eta_estimate = %s WHERE order_id = 'o-1'", [eta])
        await asyncio.sleep(1 / time_scale)
    await asyncio.sleep(2 / time_scale)
    assert runs(demo, "o-1") == before, "an eta revision woke the case"
    assert len(app.PROMPTS) == prompts
    demo.say(f"   no run: the body never read eta_estimate. Still {len(app.PROMPTS)} model turns, {before} runs")


async def damaged(demo: Demo) -> None:
    demo.say("\nc. The carrier reclassifies o-1: crushed in sorting, status 'damaged'")
    prompts = len(app.PROMPTS)
    app.PARCELS["1Z-001"] = "crushed in sorting at DEN hub"
    demo.sql("UPDATE shipping.shipments SET status = 'damaged' WHERE order_id = 'o-1'")
    await demo.until(
        lambda: {("o-1", "WH-DEN")} == app.RESERVED and {("o-1", "WH-DEN", "ground-1day")} == app.BOOKED,
        "the plan to move to Denver",
        timeout=WAIT,
    )
    await demo.until(
        lambda: app.NOTES.get("o-1", "").startswith("parcel damaged"), "the note to be edited", timeout=WAIT
    )
    assert len(app.PROMPTS) == prompts + 4  # A new investigation: its own four turns.
    assert "release WH-SLC" in app.LOG and "cancel WH-SLC" in app.LOG
    assert "edit_note" in app.LOG and "remove_note" not in app.LOG
    assert len(emails("o-1")) == 1
    demo.say("   a new delay is a new investigation, with its own observations; the old one stays sealed.")
    demo.say("   Nothing is stuck in the storm any more, so the model ships from the nearest warehouse:")
    demo.say("   released the WH-SLC unit, cancelled its booking, reserved and booked WH-DEN ground-1day")
    demo.say(f"   the note was edited in place: {app.NOTES['o-1']!r}; the email was not sent again")


async def dispatched(demo: Demo) -> None:
    demo.say("\nd. Denver dispatches the replacement")
    demo.sql("INSERT INTO shipping.dispatches VALUES ('o-1', 'WH-DEN')")
    res = await demo.until(lambda: demo.client.result("late_order", "o-1"), "o-1 to finish", timeout=WAIT)
    assert res.output == "reshipped", res
    demo.sql("UPDATE shipping.shipments SET status = 'delivered' WHERE order_id = 'o-1'")  # The row leaves.
    await asyncio.sleep(2)  # Long enough for an undo to show, if there were one.
    assert {("o-1", "WH-DEN")} == app.RESERVED and {("o-1", "WH-DEN", "ground-1day")} == app.BOOKED
    demo.say("   the case ended with ctx.end: the reservation and booking are committed and stay,")
    demo.say("   even after the original parcel's row leaves the view")


async def recovered(demo: Demo) -> None:
    demo.say("\ne. The same storm holds o-2; then the parcel gets through on its own")
    carrier_says(demo, "o-2", "weather_delay", "2026-11-30 00:00+00")
    await demo.until(
        lambda: ("o-2", "WH-SLC") in app.RESERVED and "o-2" in app.NOTES and emails("o-2"), "o-2's reship", timeout=WAIT
    )
    demo.say("   reserved and booked from WH-SLC, noted, emailed")
    carrier_says(demo, "o-2", "in_transit", "2026-11-26 00:00+00")
    await demo.until(
        lambda: (
            ("o-2", "WH-SLC") not in app.RESERVED
            and "o-2" not in app.NOTES
            and not any(b[0] == "o-2" for b in app.BOOKED)
        ),
        "o-2's reship to be undone",
        timeout=WAIT,
    )
    assert len(emails("o-2")) == 1
    demo.say("   the ETA is back before Nov 27: the row left the view, so the unit was released, the booking")
    demo.say("   cancelled and the note removed. The email was committed, so it stays sent")


if __name__ == "__main__":
    main(run)
