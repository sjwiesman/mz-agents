"""Late-order rescue: a model investigates inside a step and returns a plan, and the body acts on it.

    body:  read shipment status  ->  investigate (a step: run_agent, output=Plan)  ->  act on the plan by rule
    step:  track_parcel, get_order, stock_near, quote  ->  email_customer (commit)  ->  Plan

Each row of `shipping.late_orders` is a case: an order whose shipment is
delayed. The model's job is to find out what happened and plan a rescue. It
does that inside a step, named by its arguments `(order_id, delay)`, so a
finished investigation is fixed: later runs read the plan and ask the model
nothing. A parcel reclassified from a weather delay to damaged is another
investigation, with another plan.

The model has no `Maintain` entry. It returns a `Plan`, and the body reserves
stock and books the shipment from the plan, by rule. That is the shape to use
when an effect should not be a model's to place or to release: a model talked
out of its plan cannot release a reservation, because it never held one.
`agents/invoices` shows the other shape, a `Maintain` entry with `retract=`.
`Maintain` would be refused here anyway: a step decides once.

What the step's entries show:

- `Observe(track_parcel, bind={...})`. The carrier and tracking number are the
  shipment's. The model calls it with no arguments.
- `Read(orders, where={"customer_id": ...}, fields=("sku", "ship_zip"))`. The
  model supplies an order ID, and may read this customer's orders only. A
  parcel's last scan may mention another customer's order, and a model that
  looks it up is told "no such row".
- `Function(quote, bind=...)`: the escape hatch. It reads the order's zip
  through the turn's `ReplayCtx`, calls the quoting tool, and refuses a
  warehouse that is not one of ours. The order it quotes for is bound.
- `Commit(send_email, ...)`. Allowed in a step. The model writes the text,
  which is `detail=` on the action: when a second investigation words the
  email differently, it is the email that was already sent.
- `on_limit=GAVE_UP`. A model that keeps investigating without ever planning
  is stopped at `max_turns`, and the step returns a fallback plan, "wait",
  and declares nothing. Without `on_limit=` the loop raises
  AgentTurnLimitError, a NoDecision: the step would not seal, and the run
  would decide nothing. A step that should finish names its fallback.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The delay email: no. Committed, by the model, once for the case.
- The stock reservation and the replacement booking: yes. Maintained, by the
  body, and undone when the parcel recovers or the plan changes warehouse.

Settle windows are a second.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import App, Ctx, Idempotent, ReplayCtx, Workflow, action, observable, view
from mz_workflows.agents import Commit, Function, Observe, Read, Refused, run_agent

MAX_TURNS = 6
WAREHOUSES = ("WH-DEN", "WH-SLC")
SYSTEM = (
    "You rescue late orders. Track the parcel, look up the order, find stock near the customer and quote "
    "shipping from a warehouse that can still reach them. Email the customer about the delay, then give your plan."
)


class LateOrder(BaseModel):
    customer_id: str


class Order(BaseModel):
    customer_id: str
    sku: str
    ship_zip: str


class Shipment(BaseModel):
    carrier: str
    tracking_no: str
    status: str


class Plan(BaseModel):
    """What to do about the late order."""

    kind: Literal["reship", "wait"]
    warehouse: str | None = None
    service: str | None = None
    summary: str


class Reservation(BaseModel):
    order_id: str  # The warehouse holds one unit of the order's SKU for it.
    warehouse: str


class Booking(BaseModel):
    order_id: str
    warehouse: str
    service: str


class Email(BaseModel):
    order_id: str
    customer_id: str
    text: str = Field(description="What to tell the customer about the delay.")


late_orders = view("shipping.late_orders", key="order_id", row=LateOrder)
orders = view("shipping.orders", key="order_id", row=Order)
shipments = view("shipping.shipments", key="order_id", row=Shipment)

wf = Workflow("late_order", cases=late_orders, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
PARCELS: dict[str, str] = {}  # tracking_no -> last scan
STOCK: dict[str, list[dict]] = {}  # sku -> [{warehouse, units, miles}]
RESERVED: set[tuple[str, str]] = set()  # (order_id, warehouse)
BOOKED: set[tuple[str, str, str]] = set()  # (order_id, warehouse, service)
EMAILS: list[dict] = []
LOG: list[str] = []  # Every action body that ran, in order.
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.

GAVE_UP = Plan(kind="wait", summary="The investigation did not finish. Waiting on the carrier.")


@observable("carrier.track_parcel", version="1", description="The parcel's last scan.")
async def track_parcel(carrier: str, tracking_no: str) -> str:
    return PARCELS.get(tracking_no, "no scans")


@observable("inventory.stock_near", version="1", description="Warehouses holding a SKU, nearest to a zip code first.")
async def stock_near(sku: str, zip_code: str) -> list[dict]:
    return sorted(STOCK.get(sku, []), key=lambda s: s["miles"])


@observable("shipping.quote", version="1")
async def quote_shipping(warehouse: str, zip_code: str) -> dict:
    return {"service": "ground-1day" if warehouse == "WH-DEN" else "air-2day"}


LLM = model("llm.planner", version="planner-1", asked=PROMPTS)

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


@action(
    "email.delay",
    key=("order_id",),
    settle=SETTLE,
    idempotency=ONCE,
    detail=("text",),
    description="Email the customer about this order's delay.",
)
async def send_email(args: Email, idempotency_key: str) -> None:
    EMAILS.append(args.model_dump())


async def quote(r: ReplayCtx, bound: dict[str, Any], state: None, *, warehouse: str) -> tuple[str, None]:
    """Quote shipping from one of our warehouses to this order's address."""
    if warehouse not in WAREHOUSES:
        raise Refused(f"{warehouse} is not one of our warehouses: {', '.join(WAREHOUSES)}")
    order = r.rows(orders, fields=("ship_zip",))[bound["order_id"]]
    return f"service={(await r.observe(quote_shipping, warehouse, order.ship_zip))['service']}", state


@wf.step
async def investigate(ctx: Ctx, order_id: str, delay: str) -> Plan:
    """The model's investigation of one delay. Fixed once it returns a plan."""
    late = ctx.rows(late_orders)[order_id]
    shipment = ctx.rows(shipments, fields=("carrier", "tracking_no"))[order_id]

    result = await run_agent(
        ctx,
        LLM,
        f"order={order_id} delay={delay}",
        name="investigate",
        instructions=SYSTEM,
        output=Plan,
        max_turns=MAX_TURNS,
        on_limit=GAVE_UP,
        tools=[
            Observe(track_parcel, bind={"carrier": shipment.carrier, "tracking_no": shipment.tracking_no}),
            Read(
                orders,
                where={"customer_id": late.customer_id},
                fields=("sku", "ship_zip"),
                name="get_order",
                description="One of this customer's orders: its SKU and the zip code it ships to.",
            ),
            stock_near,
            Function(quote, bind={"order_id": order_id}),
            Commit(send_email, bind={"order_id": order_id, "customer_id": late.customer_id}, name="email_customer"),
        ],
    )
    return result.output


@wf.run
async def rescue(ctx: Ctx, late: LateOrder) -> Plan:
    shipment = ctx.rows(shipments, fields=("status",))[ctx.key]
    plan = await ctx.step(investigate, ctx.key, shipment.status)
    if plan.kind == "reship" and plan.warehouse and plan.service:
        # By rule, from the plan. The model asked for neither, so no model decision can take them back.
        ctx.maintain(reserve, Reservation(order_id=ctx.key, warehouse=plan.warehouse))
        ctx.maintain(book, Booking(order_id=ctx.key, warehouse=plan.warehouse, service=plan.service))
    return plan


APP = App(
    [wf],
    actions=[reserve, release, book, cancel, send_email],
    observables=[LLM, track_parcel, stock_near, quote_shipping],
    views=[late_orders, orders, shipments],
    code_version="agent-late-orders-1",
)
