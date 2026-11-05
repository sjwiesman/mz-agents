"""Rebooking late containers (from the logistics write-up).

A vessel's ETA slips and a refrigerated container will now miss its delivery
date. The agent picks another sailing on the route, gets a quote, asks the
operations desk when the quote is over the limit, rebooks, and tells the
customer, while other shippers book space and ETAs keep moving underneath it.

Two design choices carry the example:

- The case is the alert, not the condition. "Containers on late sailings" stops
  being true the moment the rebooking lands, which would cancel the case before
  it tells the customer. An alert row outlives the problem it was raised for.
- The model's prompt holds only facts the rebooking does not change: which
  sailings have space, not how much. Otherwise the re-run after the rebooking
  would ask the model a new question instead of replaying the answer it acted on.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailed, Endpoint, Idempotent, Workflow, Writes, action, tool


class Alert(BaseModel):
    container_id: str
    sailing_id: str  # The late sailing. The container's own sailing_id changes once rebooked.


class Plan(BaseModel):
    kind: Literal["rebook", "hold"]
    to: str | None = None


class Quote(BaseModel):
    cost_cents: int


class Rebook(BaseModel):
    container_id: str
    to: str


class Notice(BaseModel):
    customer_id: str
    case_id: str
    kind: Literal["rebooked", "hold", "declined"]
    text: str


wf = Workflow("container_exception")
wf.cases("logistics.alerts", key="case_id")
containers = wf.view("logistics.containers", key="container_id",
                     columns=("customer_id", "reefer", "deliver_by", "sailing_id"))
sailings = wf.view("logistics.sailings", key="sailing_id", columns=("route", "eta", "free_teu"))
# A view the setup defines: the sailing IDs on each route, as one JSON array. A run
# that reads it wakes when a sailing joins or leaves the route, not when one moves.
routes = wf.view("logistics.routes", key="route", columns=("sailings",))
policy = wf.view("logistics.rebook_policy", key=None, columns=("auto_limit_cents",))

QUOTES: dict[str, int] = {}  # sailing -> quoted cost, steered by the demo
BOOKINGS: list[dict] = []
NOTICES: list[dict] = []


@tool("carrier.quote", version="1")
async def quote(container_id: str, to: str) -> Quote:
    return Quote(cost_cents=QUOTES[to])


@action(
    "carrier.rebook",
    key=("container_id",),
    settle=timedelta(seconds=1),
    writes=[Writes(containers, "container_id", "sailing_id", lambda current, r: r.to)],
    idempotency=Idempotent(ttl=timedelta(hours=24)),
)
async def rebook(args: Rebook, idempotency_key: str) -> None:
    BOOKINGS.append(args.model_dump())


@action("email.notify", key=("customer_id", "case_id", "kind"), settle=timedelta(seconds=1),
        idempotency=Idempotent(ttl=timedelta(hours=24)))
async def notify(args: Notice, idempotency_key: str) -> None:
    NOTICES.append(args.model_dump())


def plan_prompt(reefer: bool, deliver_by: datetime, late_eta: datetime, options: list[list[str]]) -> str:
    return (f"A {'refrigerated' if reefer else 'dry'} container must arrive by {deliver_by.date()}; its sailing "
            f"now arrives {late_eta.date()}. Sailings with space that arrive in time: {options}. "
            f"Answer rebook with the sailing to move it to, or hold.")


@wf.step
async def handle(ctx: Ctx[str], alert: Alert) -> dict:
    box = ctx.read(containers, alert.container_id, fields=("customer_id", "reefer", "deliver_by"))
    late = ctx.read(sailings, alert.sailing_id, fields=("route", "eta"))
    deliver_by, late_eta = datetime.fromisoformat(box.deliver_by), datetime.fromisoformat(late.eta)
    if late_eta <= deliver_by:
        ctx.finish()  # The delay recovered.
        return {"action": "none"}

    options = []
    for sid in ctx.read(routes, late.route, fields=("sailings",)).sailings:
        if sid == alert.sailing_id:
            continue
        s = ctx.read(sailings, sid, fields=("eta", "free_teu"))
        eta = datetime.fromisoformat(s.eta)
        if s.free_teu > 0 and eta <= deliver_by:
            options.append([sid, eta.date().isoformat()])

    plan = await ctx.model(plan_prompt(box.reefer, deliver_by, late_eta, options), output=Plan)
    if plan.kind == "hold" or plan.to not in [o[0] for o in options]:
        ctx.act(notify, Notice(customer_id=box.customer_id, case_id=ctx.key, kind="hold",
                               text=f"Your container is delayed to {late_eta.date()}."))
        ctx.finish()
        return {"action": "hold"}

    q = await ctx.tool(quote, alert.container_id, plan.to, fresh_for=timedelta(minutes=15))
    limit = ctx.read(policy, fields=("auto_limit_cents",)).auto_limit_cents
    if q.cost_cents > limit:
        decision = await ctx.approval("rebook", show={"to": plan.to, "cost_cents": q.cost_cents}, queue="ops",
                                      timeout=timedelta(hours=6))
        if decision.outcome != "approved":
            ctx.act(notify, Notice(customer_id=box.customer_id, case_id=ctx.key, kind="declined",
                                   text=f"Your container is delayed to {late_eta.date()}."))
            ctx.finish()
            return {"action": "declined"}

    try:
        await ctx.confirmed(ctx.act(rebook, Rebook(container_id=alert.container_id, to=plan.to)))
    except EffectFailed as e:
        ctx.finish()
        return {"action": "rebook_failed", "state": e.state}
    ctx.act(notify, Notice(customer_id=box.customer_id, case_id=ctx.key, kind="rebooked",
                           text=f"Your container moved to sailing {plan.to}."))
    ctx.finish()
    return {"rebooked_to": plan.to, "cost_cents": q.cost_cents}


ENDPOINT = Endpoint([wf], actions=[rebook, notify], tools=[quote], code_version="rebooking-1")
