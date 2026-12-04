"""Inventory reorder: a purchase order for each dip below the reorder point.

    view:  inventory_position = on_hand (warehouse_stock) + on_order (open purchase_orders)
    cases: skus_below_reorder_point (on_hand + on_order < reorder_point)
    body:  plan_order (step)  ->  buyer_review (step, large orders only)  ->  commit create_po

Each row of `skus_below_reorder_point` is a case: one dip of one SKU. The body
plans an order from the last 28 days of sales, asks a buyer about large ones,
and places it.

Why the order is committed, not maintained. Ask of each effect: if the reason
for it goes away, should it be taken back? The reason for this order is the
dip. The dip ends because the order was placed: once the supplier confirms it,
`on_order` rises, the SKU leaves the cases view and the case ends. An order
that was maintained would be cancelled by that very departure. A purchase
order is a decision taken at a moment, so it is committed, and it stands
whatever the stock does next. The supplier does accept cancellations, so
`create_po` declares one as its `undo=`; a commit is never undone by the
engine all the same, and only an operator, or another workflow that maintains
orders, would use it.

Two things still keep a commit from being sent too eagerly:

- The settle window. A commit is withdrawn if the case stops declaring it, or
  its row leaves, before it is sent. A sale and a return a moment apart, which
  wobble the SKU across its reorder point, order nothing.
- The steps. `plan_order` computes the quantity once and is sealed when it
  returns, so later sales do not change an order already being placed.
  `buyer_review` is live while it waits: if the stock recovers before the buyer
  answers, the row leaves and the request leaves the buyers' queue.

A supplier cancelling an order is just data: the order stops counting as on
order, the SKU drops below its reorder point again, and that new dip is a new
case that plans and places a fresh order.

There is no model here. Planning is arithmetic over the data, and the person
in the loop is the buyer. The settle window is twenty seconds, so the demo can
be watched; production would use something closer to fifteen minutes.
"""

from __future__ import annotations

import math
from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view


class Low(BaseModel):
    """A row of the cases view: a SKU whose stock position is below its reorder point."""

    on_hand: int
    on_order: int
    reorder_point: int


class Position(BaseModel):
    on_hand: int
    on_order: int


class Sku(BaseModel):
    supplier_id: str
    unit_cost_cents: int


class Supplier(BaseModel):
    lead_time_days: int
    min_qty: int


class Sales(BaseModel):
    units_28d: int


class Policy(BaseModel):
    buyer_review_over_cents: int


class Plan(BaseModel):
    sku: str
    supplier_id: str
    qty: int
    unit_cost_cents: int
    value_cents: int
    reason: str


class PurchaseOrder(BaseModel):
    sku: str
    supplier_id: str
    qty: int


class PoCancellation(BaseModel):
    sku: str
    po_number: str


below = view("inventory.skus_below_reorder_point", key="sku", row=Low)
positions = view("inventory.inventory_position", key="sku", row=Position)
skus = view("inventory.skus", key="sku", row=Sku)
suppliers = view("inventory.suppliers", key="supplier_id", row=Supplier)
sales = view("inventory.sales_28d", key="sku", row=Sales)
policy = view("inventory.reorder_policy", key="policy_id", row=Policy)

wf = Workflow("reorder", cases=below, grace=timedelta(0))

COVER_DAYS = 14  # Stock to hold beyond the supplier's lead time.

# Stand-ins for the supplier's ordering system, so the demo can steer and inspect it.
ORDERS: dict[str, tuple[str, dict]] = {}  # idempotency key -> (PO number, args)
CANCELLED: list[dict] = []


@action("supplier.cancel_po", key=("sku",), idempotency=Idempotent(ttl=timedelta(days=1)), retry=Retry(max_attempts=5))
async def cancel_po(args: PoCancellation, idempotency_key: str) -> None:
    CANCELLED.append(args.model_dump())


@action(
    "supplier.create_po",
    key=("sku",),
    settle=timedelta(seconds=20),
    idempotency=Idempotent(ttl=timedelta(days=1)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=cancel_po,
    undo_args=lambda po, number: PoCancellation(sku=po.sku, po_number=number),
)
async def create_po(args: PurchaseOrder, idempotency_key: str) -> str:
    """Places the order and returns its PO number. The supplier deduplicates by
    idempotency key, so a repeated request returns the first order's number."""
    if idempotency_key not in ORDERS:
        ORDERS[idempotency_key] = (f"PO-{1001 + len(ORDERS)}", args.model_dump())
    return ORDERS[idempotency_key][0]


@wf.step
async def plan_order(ctx: Ctx, sku: str) -> Plan:
    """How much to order: enough to cover the lead time plus COVER_DAYS at the last
    28 days' rate of sale, and at least the supplier's minimum. Sealed once it
    returns, so the sales that follow do not re-plan an order being placed."""
    item = ctx.rows(skus)[sku]
    supplier = ctx.rows(suppliers)[item.supplier_id]
    pos = ctx.rows(positions)[sku]
    sold = ctx.rows(sales).get(sku)
    per_day = (sold.units_28d if sold else 0) / 28
    target = math.ceil(per_day * (supplier.lead_time_days + COVER_DAYS))
    need = target - pos.on_hand - pos.on_order
    qty = max(need, supplier.min_qty)
    return Plan(
        sku=sku,
        supplier_id=item.supplier_id,
        qty=qty,
        unit_cost_cents=item.unit_cost_cents,
        value_cents=qty * item.unit_cost_cents,
        reason=f"{per_day:g}/day over {supplier.lead_time_days}+{COVER_DAYS} days is {target}; "
        f"{pos.on_hand} on hand, {pos.on_order} on order",
    )


@wf.step
async def buyer_review(ctx: Ctx, plan: Plan) -> Plan | None:
    """A buyer approves, edits or rejects a large order. Live while it waits: the
    SKU recovering ends the case and takes the request out of the queue."""
    decision = await ctx.approval("purchase_order", show=plan, material=("qty",), queue="buyers")
    if decision.outcome == "edited":
        edited = Plan.model_validate(decision.edited)
        return edited.model_copy(update={"value_cents": edited.qty * plan.unit_cost_cents})
    if decision.outcome == "approved":
        return plan
    return None


@wf.run
async def reorder(ctx: Ctx, low: Low) -> str:
    plan = await ctx.step(plan_order, ctx.key)
    if plan.value_cents > ctx.rows(policy)["default"].buyer_review_over_cents:
        reviewed = await ctx.step(buyer_review, plan)
        if reviewed is None:
            return "declined by the buyer"
        plan = reviewed
    po_number = await ctx.commit(
        create_po, PurchaseOrder(sku=plan.sku, supplier_id=plan.supplier_id, qty=plan.qty), once_per="case"
    )
    return po_number


ENDPOINT = Endpoint(
    [wf],
    actions=[create_po, cancel_po],
    views=[below, positions, skus, suppliers, sales, policy],
    code_version="reorder-1",
)
