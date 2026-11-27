"""Rebooking late containers.

A vessel's ETA slips and a refrigerated container will now miss its delivery
date. The agent picks another sailing on the route, gets a quote, asks the
operations desk when the quote is over the limit, rebooks, and tells the
customer, while other shippers book space and ETAs keep moving underneath it.

Two design choices carry the example:

- The case is the alert, not the condition. "Containers on late sailings" stops
  being true the moment the rebooking lands, which would end the case and
  withdraw the customer's notice before it is sent. An alert row outlives the
  problem it was raised for.
- The rebooking and the notices are decisions taken once, so each is
  committed, and every branch returns `ctx.end(...)` to end the case.
- The model's prompt holds only facts the rebooking does not change: which
  sailings have space for this container, not how much, and the sailing the
  container is already on has space for it. Otherwise the re-run after the
  rebooking would ask the model a new question instead of replaying the answer
  it acted on, and taking a sailing's last slot would withdraw the rebooking.
"""

from __future__ import annotations

import ast
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectError, Endpoint, Idempotent, Workflow, action, observable, view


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


# Rows the body reads. A read returns the view's row model, parsed (Materialize
# timestamps become datetimes), and only its fields are premises. The carrier
# moves a container's sailing_id and takes the slot in one transaction.
class Container(BaseModel):
    customer_id: str
    sailing_id: str
    reefer: bool
    deliver_by: datetime


class Sailing(BaseModel):
    route: str
    eta: datetime
    free_teu: int


class Route(BaseModel):
    sailings: list[str]


class Policy(BaseModel):
    auto_limit_cents: int


class Notice(BaseModel):
    customer_id: str
    case_id: str
    kind: Literal["rebooked", "hold", "declined"]
    text: str


alerts = view("logistics.alerts", key="case_id", row=Alert)
containers = view("logistics.containers", key="container_id", row=Container)
sailings = view("logistics.sailings", key="sailing_id", row=Sailing)
# A view the setup defines: the sailing IDs on each route, as one JSON array. A run
# that reads it wakes when a sailing joins or leaves the route, not when one moves.
routes = view("logistics.routes", key="route", row=Route)
policy = view("logistics.rebook_policy", key="policy_id", row=Policy)

wf = Workflow("container_exception", cases=alerts, grace=timedelta(0))

QUOTES: dict[str, int] = {}  # sailing -> quoted cost, steered by the demo
BOOKINGS: list[dict] = []
NOTICES: list[dict] = []
PROMPTS: list[str] = []  # Every prompt the model was asked, so the demo can count what was paid for.


def llm(prompt: str) -> Any:
    """A stand-in model: picks the earliest sailing offered, or holds when there is none."""
    PROMPTS.append(prompt)
    options = ast.literal_eval(prompt.split("arrive in time: ", 1)[1].split(". Answer", 1)[0])
    if not options:
        return {"kind": "hold"}
    return {"kind": "rebook", "to": min(options, key=lambda o: o[1])[0]}


@observable("carrier.quote", version="1")
async def quote(container_id: str, to: str) -> Quote:
    return Quote(cost_cents=QUOTES[to])


@action(
    "carrier.rebook",
    key=("container_id",),
    settle=timedelta(seconds=1),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
)
async def rebook(args: Rebook, idempotency_key: str) -> None:
    BOOKINGS.append(args.model_dump())


@action(
    "email.notify",
    key=("customer_id", "case_id", "kind"),
    settle=timedelta(seconds=1),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
)
async def notify(args: Notice, idempotency_key: str) -> None:
    NOTICES.append(args.model_dump())


# The model is called through an observable. Its answer is recorded per case and reused while the prompt is
# unchanged. Bump `version` when the model or its settings change, so recorded answers are asked again.
@observable("llm.plan", version="fake-1")
async def plan_rebooking(prompt: str) -> Plan:
    return llm(prompt)


def plan_prompt(reefer: bool, deliver_by: datetime, late_eta: datetime, options: list[list[str]]) -> str:
    return (
        f"A {'refrigerated' if reefer else 'dry'} container must arrive by {deliver_by.date()}; its sailing "
        f"now arrives {late_eta.date()}. Sailings with space that arrive in time: {options}. "
        f"Answer rebook with the sailing to move it to, or hold."
    )


@wf.run
async def handle(ctx: Ctx, alert: Alert) -> dict:
    box = ctx.rows(containers)[alert.container_id]
    late = ctx.rows(sailings, fields=("route", "eta"))[alert.sailing_id]
    deliver_by, late_eta = box.deliver_by, late.eta
    if late_eta <= deliver_by:
        return ctx.end({"action": "none"})  # The delay recovered.

    options = []
    for sid in ctx.rows(routes)[late.route].sailings:
        if sid == alert.sailing_id:
            continue
        s = ctx.rows(sailings, fields=("eta", "free_teu"))[sid]
        if (s.free_teu > 0 or sid == box.sailing_id) and s.eta <= deliver_by:
            options.append([sid, s.eta.date().isoformat()])

    plan = await ctx.observe(plan_rebooking, plan_prompt(box.reefer, deliver_by, late_eta, options))
    to = plan.to
    if plan.kind == "hold" or to is None or to not in [o[0] for o in options]:
        ctx.commit(
            notify,
            Notice(
                customer_id=box.customer_id,
                case_id=ctx.key,
                kind="hold",
                text=f"Your container is delayed to {late_eta.date()}.",
            ),
        )
        return ctx.end({"action": "hold"})

    q = await ctx.observe(quote, alert.container_id, to, expire_after=timedelta(minutes=15))
    limit = ctx.rows(policy)["default"].auto_limit_cents
    if q.cost_cents > limit:
        decision = await ctx.approval(
            "rebook", show={"to": to, "cost_cents": q.cost_cents}, queue="ops", timeout=timedelta(hours=6)
        )
        if decision.outcome != "approved":
            ctx.commit(
                notify,
                Notice(
                    customer_id=box.customer_id,
                    case_id=ctx.key,
                    kind="declined",
                    text=f"Your container is delayed to {late_eta.date()}.",
                ),
            )
            return ctx.end({"action": "declined"})

    try:
        await ctx.commit(rebook, Rebook(container_id=alert.container_id, to=to))
    except EffectError as e:
        return ctx.end({"action": "rebook_failed", "state": e.state})
    ctx.commit(
        notify,
        Notice(
            customer_id=box.customer_id, case_id=ctx.key, kind="rebooked", text=f"Your container moved to sailing {to}."
        ),
    )
    return ctx.end({"rebooked_to": to, "cost_cents": q.cost_cents})


ENDPOINT = Endpoint(
    [wf],
    actions=[rebook, notify],
    observables=[quote, plan_rebooking],
    views=[alerts, containers, sailings, routes, policy],
    code_version="rebooking-1",
)
