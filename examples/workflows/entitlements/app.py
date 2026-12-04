"""Entitlements: access that follows a subscription, and warehouse holds that follow a recall.

Two workflows, one shape: the body states what should be true for the row it
reads, and the engine makes the outside world match. Neither keeps a record of
what it granted or held, and no model is involved.

`subscription` has a case for every subscription in `billing.subscriptions`. Its
rows stay, so a case lives as long as the subscription does and follows it
through every change of plan and status.

For each effect, ask: if the reason for this goes away, should it be taken back?

- **Access: yes, maintain.** Access is a picture of the subscription. While its
  status is active or trialing the body maintains the grant. A pause means a run
  that declares no grant, so the engine revokes it (`undo=revoke`). A resume
  declares it again, and the engine grants it again. A plan change maintains the
  same business key with other args, and `update=change_plan` changes the grant
  in place instead of revoking and granting.
- **Welcome email: no, commit.** It is sent once per subscription. Every run
  declares it, and a commit is once for the row by default (`once_per="row"`), so
  pausing, resuming and changing plans never send it again, nor does a
  subscription that leaves and comes back.

`recall_hold` has a case for every open order of a recalled SKU, from
`quality.recalled_orders`. Its rows leave when the recall is lifted.

- **Warehouse hold: yes, maintain.** The order is held because of the recall.
  When the recall is lifted the rows leave the view, the cases end, and the
  engine releases every hold (`undo=release`). The cases view says when the
  reason is gone, so the body is one line.

Serve it with `mz-workflows serve examples.workflows.entitlements.app:ENDPOINT`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Idempotent, NotIdempotent, Retry, Workflow, action, view


class Subscription(BaseModel):
    user_id: str
    plan: Literal["basic", "pro", "team"]
    status: Literal["trialing", "active", "paused", "canceled"]


class Grant(BaseModel):
    sub_id: str
    user_id: str
    plan: str


class Welcome(BaseModel):
    sub_id: str
    user_id: str


class RecalledOrder(BaseModel):
    sku: str
    recall_id: str


class Hold(BaseModel):
    order_id: str
    recall_id: str


subscriptions = view("billing.subscriptions", key="sub_id", row=Subscription)
recalled_orders = view("quality.recalled_orders", key="order_id", row=RecalledOrder)

subscription = Workflow("subscription", cases=subscriptions, grace=timedelta(0))
recall_hold = Workflow("recall_hold", cases=recalled_orders, grace=timedelta(0))

# Stand-ins for the access service, the mailer and the warehouse, so the demo can inspect what was done.
SENT: list[tuple[str, dict]] = []  # (action, args), in the order they ran.

DAY = timedelta(days=1)
RETRY = Retry(max_attempts=5, backoff=timedelta(seconds=1))
SETTLE = timedelta(seconds=1)  # A status that flaps back within the window sends nothing.


@action("access.revoke", key=("sub_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def revoke(args: Grant, idempotency_key: str) -> None:
    SENT.append(("access.revoke", args.model_dump()))


@action("access.change_plan", key=("sub_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def change_plan(args: Grant, idempotency_key: str) -> None:
    SENT.append(("access.change_plan", args.model_dump()))


@action(
    "access.grant",
    key=("sub_id",),
    settle=SETTLE,
    idempotency=Idempotent(ttl=DAY),
    retry=RETRY,
    undo=revoke,
    update=change_plan,
)
async def grant_access(args: Grant, idempotency_key: str) -> None:
    SENT.append(("access.grant", args.model_dump()))


@action("email.welcome", key=("sub_id",), settle=SETTLE, idempotency=NotIdempotent())
async def send_welcome(args: Welcome, idempotency_key: str) -> None:
    SENT.append(("email.welcome", args.model_dump()))


@action("warehouse.release", key=("order_id",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def release(args: Hold, idempotency_key: str) -> None:
    SENT.append(("warehouse.release", args.model_dump()))


@action("warehouse.hold", key=("order_id",), settle=SETTLE, idempotency=Idempotent(ttl=DAY), retry=RETRY, undo=release)
async def hold(args: Hold, idempotency_key: str) -> None:
    SENT.append(("warehouse.hold", args.model_dump()))


@subscription.run
async def entitle(ctx: Ctx, sub: Subscription) -> str:
    ctx.commit(send_welcome, Welcome(sub_id=ctx.key, user_id=sub.user_id))
    if sub.status in ("active", "trialing"):
        ctx.maintain(grant_access, Grant(sub_id=ctx.key, user_id=sub.user_id, plan=sub.plan))
        return f"granted {sub.plan}"
    return sub.status


@recall_hold.run
async def hold_order(ctx: Ctx, order: RecalledOrder) -> str:
    ctx.maintain(hold, Hold(order_id=ctx.key, recall_id=order.recall_id))
    return "held"


ENDPOINT = Endpoint(
    [subscription, recall_hold],
    actions=[grant_access, change_plan, revoke, send_welcome, hold, release],
    views=[subscriptions, recalled_orders],
    code_version="entitlements-1",
)
