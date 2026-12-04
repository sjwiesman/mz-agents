"""Late-order rescue: a carrier delay puts an order past its promised date.

    body:  read shipment (carrier, status)  ->  investigate (step, keyed by its args)
           ->  email (commit)  ->  reservation + booking + note (maintain)  ->  end on dispatch

Each row of `shipping.late_orders` is a case: an order whose shipment's ETA is
past its promised date. In `investigate` the model picks tools in a loop (track
the parcel, find stock, quote shipping) until it returns a plan. Each call is a
`ctx.observe`, recorded and replayed rather than paid for twice. The step is named
by its arguments, `(order_id, delay)`: a parcel reclassified from a weather
delay to damaged is a new investigation, and the old one stays sealed.

The body reads the shipment's `carrier` and `status` only, and the cases view
leaves out `eta_estimate`, which the carrier revises all day: a revision that
keeps the order late wakes nothing.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The delay email: no. Once read, it is a fact. Committed, so a new
  investigation does not send it twice and a recovered parcel does not unsend it.
- The stock reservation and the replacement booking: yes. If the parcel
  recovers, the unit goes back on the shelf and the pickup is cancelled; if the
  plan changes warehouse, the old ones are undone and new ones made. Maintained,
  with `undo=`, until the warehouse dispatches: then the body commits them and ends.
- The note on the order page: yes, it shows the current plan. Maintained, with
  `update=`, so a new plan edits it in place.

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Workflow, action, observable, view

MAX_MOVES = 6  # Model turns per investigation, at most.


class LateOrder(BaseModel):
    customer_id: str
    promised_by: datetime


class Order(BaseModel):
    sku: str
    ship_zip: str


class Shipment(BaseModel):
    carrier: str
    tracking_no: str
    status: str
    eta_estimate: datetime  # Revised constantly. The body never reads it.


class Dispatch(BaseModel):
    warehouse: str


class Plan(BaseModel):
    kind: Literal["reship", "wait"]
    warehouse: str | None = None
    service: str | None = None
    summary: str


class Move(BaseModel):
    kind: Literal["call", "plan"]
    tool: str | None = None
    args: list[str] = []
    plan: Plan | None = None


class Reservation(BaseModel):
    order_id: str  # The warehouse holds one unit of the order's SKU for it.
    warehouse: str


class Booking(BaseModel):
    order_id: str
    warehouse: str
    service: str


class Note(BaseModel):
    order_id: str
    text: str


class Email(BaseModel):
    order_id: str
    customer_id: str
    purpose: str
    text: str


late_orders = view("shipping.late_orders", key="order_id", row=LateOrder)
orders = view("shipping.orders", key="order_id", row=Order)
shipments = view("shipping.shipments", key="order_id", row=Shipment)
dispatches = view("shipping.dispatches", key="order_id", row=Dispatch)

wf = Workflow("late_order", cases=late_orders, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
PARCELS: dict[str, str] = {}  # tracking_no -> last scan
STOCK: dict[str, list[dict]] = {}  # sku -> [{warehouse, units, miles}]
RESERVED: set[tuple[str, str]] = set()  # (order_id, warehouse)
BOOKED: set[tuple[str, str, str]] = set()  # (order_id, warehouse, service)
NOTES: dict[str, str] = {}  # order_id -> note text
EMAILS: list[dict] = []
LOG: list[str] = []  # Every action and observable body that ran, in order.
PROMPTS: list[list[dict]] = []  # Every transcript the model was asked, so the demo can count what was paid for.


@observable("carrier.track_parcel", version="1")
async def track_parcel(carrier: str, tracking_no: str) -> str:
    LOG.append(f"track_parcel {tracking_no}")
    return PARCELS.get(tracking_no, "no scans")


@observable("inventory.stock_near", version="1")
async def stock_near(sku: str, zip_code: str) -> list[dict]:
    LOG.append(f"stock_near {sku}")
    return sorted(STOCK.get(sku, []), key=lambda s: s["miles"])


@observable("shipping.quote", version="1")
async def quote_shipping(warehouse: str, zip_code: str) -> dict:
    LOG.append(f"quote_shipping {warehouse}")
    return {"service": "ground-1day" if warehouse == "WH-DEN" else "air-2day"}


TOOLS = {"track_parcel": track_parcel, "stock_near": stock_near, "quote_shipping": quote_shipping}


def claude(messages: list[dict]) -> Any:
    """A stand-in model: tracks the parcel, finds stock, quotes the nearest usable warehouse, then plans.
    A weather delay avoids the warehouse in the city the parcel is stuck in; a damaged parcel takes the nearest."""
    PROMPTS.append(messages)
    facts = dict(re.findall(r"(\w+)=(\S+)", messages[0]["content"]))
    seen = {m["tool"]: m["content"] for m in messages[1:] if m["role"] == "tool"}
    if "track_parcel" not in seen:
        return {"kind": "call", "tool": "track_parcel", "args": [facts["carrier"], facts["tracking"]]}
    if "stock_near" not in seen:
        return {"kind": "call", "tool": "stock_near", "args": [facts["sku"], facts["zip"]]}
    stuck_in = seen["track_parcel"].split(" hub")[0].split()[-1]  # "held at DEN hub" -> "DEN"
    usable = [s for s in seen["stock_near"] if s["units"] > 0]
    if facts["delay"] != "damaged":
        usable = [s for s in usable if s["warehouse"] != f"WH-{stuck_in}"]
    if not usable:
        return {"kind": "plan", "plan": {"kind": "wait", "summary": "No stock to reship from; waiting on the carrier."}}
    wh = usable[0]["warehouse"]
    if "quote_shipping" not in seen:
        return {"kind": "call", "tool": "quote_shipping", "args": [wh, facts["zip"]]}
    service = seen["quote_shipping"]["service"]
    why = "parcel damaged" if facts["delay"] == "damaged" else f"parcel stuck at {stuck_in}"
    plan = {"kind": "reship", "warehouse": wh, "service": service, "summary": f"{why}: reship from {wh} {service}"}
    return {"kind": "plan", "plan": plan}


# The model is called through an observable: each turn is recorded per case and replayed while the
# transcript is unchanged.
@observable("llm.next_move", version="fake-1")
async def next_move(messages: list[dict]) -> Move:
    return claude(messages)


SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("inventory.release", key=("order_id",), idempotency=ONCE)
async def release(args: Reservation, idempotency_key: str) -> None:
    LOG.append(f"release {args.warehouse}")
    RESERVED.discard((args.order_id, args.warehouse))


@action("inventory.reserve", key=("order_id",), settle=SETTLE, idempotency=ONCE, undo=release)
async def reserve(args: Reservation, idempotency_key: str) -> None:
    LOG.append(f"reserve {args.warehouse}")
    RESERVED.add((args.order_id, args.warehouse))


@action("shipping.cancel", key=("order_id",), idempotency=ONCE)
async def cancel(args: Booking, idempotency_key: str) -> None:
    LOG.append(f"cancel {args.warehouse}")
    BOOKED.discard((args.order_id, args.warehouse, args.service))


@action("shipping.book", key=("order_id",), settle=SETTLE, idempotency=ONCE, undo=cancel)
async def book(args: Booking, idempotency_key: str) -> None:
    LOG.append(f"book {args.warehouse}")
    BOOKED.add((args.order_id, args.warehouse, args.service))


@action("orders.remove_note", key=("order_id",))
async def remove_note(args: Note, idempotency_key: str) -> None:
    LOG.append("remove_note")
    NOTES.pop(args.order_id, None)


@action("orders.edit_note", key=("order_id",))
async def edit_note(args: Note, idempotency_key: str) -> None:
    LOG.append("edit_note")
    NOTES[args.order_id] = args.text


@action("orders.note", key=("order_id",), settle=SETTLE, undo=remove_note, update=edit_note)
async def note(args: Note, idempotency_key: str) -> None:
    LOG.append("note")
    NOTES[args.order_id] = args.text


@action("email.send", key=("order_id", "purpose"), settle=SETTLE, idempotency=ONCE)
async def send_email(args: Email, idempotency_key: str) -> None:
    LOG.append("email")
    EMAILS.append(args.model_dump())


@wf.step
async def investigate(ctx: Ctx, order_id: str, delay: str) -> Plan:
    """Sealed once it returns: the plan for this delay is never re-derived. A new delay is a new instance."""
    order = ctx.rows(orders)[order_id]
    ship = ctx.rows(shipments, fields=("carrier", "tracking_no"))[order_id]
    brief = (
        f"Order {order_id} will miss its promised date. delay={delay} carrier={ship.carrier} "
        f"tracking={ship.tracking_no} sku={order.sku} zip={order.ship_zip} . "
        f"Use the tools to decide: reship a replacement, or wait."
    )
    messages: list[dict] = [{"role": "user", "content": brief}]
    for _ in range(MAX_MOVES):
        move = await ctx.observe(next_move, messages)
        if move.kind == "plan" and move.plan is not None:
            return move.plan
        fn = TOOLS.get(move.tool or "")
        result = await ctx.observe(fn, *move.args) if fn else "error: no such tool"
        messages.append({"role": "tool", "tool": move.tool, "content": result})
    return Plan(kind="wait", summary=f"No plan after {MAX_MOVES} moves.")


@wf.run
async def rescue(ctx: Ctx, late: LateOrder) -> str:
    ship = ctx.rows(shipments, fields=("carrier", "status"))[ctx.key]
    plan = await ctx.step(investigate, ctx.key, ship.status)

    then = "we are sending a replacement" if plan.kind == "reship" else "we are watching it closely"
    text = f"Your order {ctx.key} will not arrive by {late.promised_by.date()} ({ship.carrier}); {then}."
    ctx.commit(send_email, Email(order_id=ctx.key, customer_id=late.customer_id, purpose="delay", text=text))
    noted = Note(order_id=ctx.key, text=plan.summary)
    ctx.maintain(note, noted)
    if plan.kind != "reship" or plan.warehouse is None or plan.service is None:
        return "waiting"
    reservation = Reservation(order_id=ctx.key, warehouse=plan.warehouse)
    booking = Booking(order_id=ctx.key, warehouse=plan.warehouse, service=plan.service)
    ctx.maintain(reserve, reservation)
    ctx.maintain(book, booking)
    if ctx.key in ctx.rows(dispatches):
        # The replacement is on its way: the reservation, booking and note stay.
        ctx.commit(note, noted)
        ctx.commit(reserve, reservation)
        ctx.commit(book, booking)
        return ctx.end("reshipped")
    return "reshipping"


ENDPOINT = Endpoint(
    [wf],
    actions=[reserve, release, book, cancel, note, edit_note, remove_note, send_email],
    observables=[track_parcel, stock_near, quote_shipping, next_move],
    views=[late_orders, orders, shipments, dispatches],
    code_version="late-orders-1",
)
