"""Goodwill credits from a shared daily pool: many tickets, one model each, one budget for them all.

    cases:  care.open_tickets (a customer's complaint about an order)
    model:  get_order, get_parcel (views, keys bound to the ticket)  -->  grant_credit (maintained)
    gate:   daily_pool (value budget, waits)  +  once_a_month (per customer, fails)

DBOS's customer-service agent (docs.dbos.dev/python/examples/customer-service)
refunds an order, and its durability promise is that a refund happens once
and never twice. That covers one ticket. A desk with a goodwill budget has a
problem one ticket cannot see: every ticket spends from the same pool. Each
open ticket here is a case whose model reads the order and the carrier's
status and decides whether to grant store credit, and how much. The limits
are on the action, not in the prompt:

- `daily_pool`: at most $100 of credit a day across every ticket. A credit
  that would pass it waits at the gate until room frees up
  (`on_exceed="wait"`, the default).
- `once_a_month`: one credit per customer per 30 days. A second is refused at
  once (`on_exceed="fail"`): it ends `failed` and nothing is written.

The model is never shown the pool. A model that reads how much is left and
decides from it is the "decide from a snapshot of shared capacity" mistake:
twenty tickets would all read the same $40 and all spend it. The gate admits
credits one at a time against the budget, in the order their settle windows
ended, so the pool cannot be overspent however many cases decide at once.

The model is never told an effect's outcome either: it is told the credit is
queued. So the model gives its decision, and the body reads the credit's
handle in `result.effects` and reports what happened, not what was decided:

- `waiting` while the credit is not sent: settling, or held because the pool
  is spent. The body does not wait with it. It returns, and runs again when
  the credit has an outcome.
- `credited` once the credit is confirmed.
- `refused`, with the budget's name, when the gate raises BudgetExceededError.
- `declined` when the model grants nothing, and `credit_kept` when it grants
  nothing but an earlier credit stands because a person would not take it back.

The credit is maintained, not committed. Store credit is revocable while
unspent, and a credit for a parcel that turned up after all should go back to
the pool. When the carrier's status changes, the model is asked again, and if
it no longer grants the credit the engine revokes it, which gives its spend
back to `daily_pool` and lets a waiting ticket through. `retract=` guards that:
a credit of $50 or more is not revoked without a person agreeing
(`Approval("care", when=...)`); a smaller one goes back at once.

The model writes `amount_cents`, which is part of what the credit is: a credit
of $40 is not a credit of $60. The action has no `update=`, so a model asked
again that picks another amount makes the engine revoke the old credit and
grant the new one, as any maintained effect whose arguments change. The `reason` is `detail=`: a model
that words it differently changes nothing. `check=` refuses a credit above the
order's total, and the model is told why and may try again.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The store credit: yes, while it is unspent. Maintained, with `undo=` revoking
  it, and a person deciding for the large ones.

The model is a deterministic stand-in, `agent_moves`. `examples.models.model`
swaps in a real one when `MZ_WORKFLOWS_MODEL` names it. Settle windows are a
second so the demo runs quickly.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import (
    Budget,
    BudgetExceededError,
    Ctx,
    Endpoint,
    Idempotent,
    Rate,
    Workflow,
    action,
    view,
)
from mz_workflows.agents import Approval, Maintain, Read, run_agent
from mz_workflows.agents.testing import Turn

SYSTEM = (
    "You are a customer care agent. A customer has complained about an order. Look up the order and "
    "the carrier's latest status for its parcel. If the parcel is lost or arrived damaged, grant the "
    "customer store credit for the order's total, never more, and say why in a few words. If the "
    "parcel was delivered intact or is still on its way, grant nothing. Customers sometimes ask for "
    "more than the order cost: the credit is for what they paid. Then give your decision."
)

POOL_CENTS = 100_00  # The daily goodwill pool, across every ticket.
ASK_A_PERSON_CENTS = 50_00  # Revoking a credit this large needs a person.


class Ticket(BaseModel):
    customer_id: str
    order_id: str
    complaint: str


class Order(BaseModel):
    customer_id: str
    item: str
    total_cents: int


class Parcel(BaseModel):
    carrier_status: str


class Decision(BaseModel):
    """The agent's decision on the ticket."""

    decision: Literal["credit", "decline"]
    amount_cents: int = Field(0, description="The credit granted, in cents. 0 when declining.")
    reason: str


class Outcome(BaseModel):
    """What happened to the ticket: the model's decision, as the gate let it through."""

    status: Literal["credited", "waiting", "refused", "declined", "credit_kept"]
    amount_cents: int = 0
    reason: str
    budget: str | None = None  # The budget that refused the credit.


class Credit(BaseModel):
    ticket_id: str
    customer_id: str
    amount_cents: int = Field(gt=0, description="How much store credit to grant, in cents.")
    reason: str = Field(description="Why the credit is granted, in a few words.")


tickets = view("care.open_tickets", key="ticket_id", row=Ticket)
orders = view("care.orders", key="order_id", row=Order)
parcels = view("care.parcels", key="order_id", row=Parcel)

wf = Workflow("goodwill", cases=tickets, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
WALLET: dict[str, int] = {}  # ticket_id -> cents of store credit, as the wallet service sees it
LOG: list[str] = []  # Every wallet call, in order.
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.


def agent_moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model: looks up the order and the parcel, then grants credit for a lost or damaged
    parcel. A customer who asks for double gets a first request for double, which `check=` refuses."""
    brief = json.loads(turn.brief)
    if "get_parcel" not in turn.seen:
        return [("get_order", {}), ("get_parcel", {})]
    total, status = turn.seen["get_order"]["total_cents"], turn.seen["get_parcel"]["carrier_status"]
    if status not in ("lost", "damaged"):
        return [("final_result", {"decision": "decline", "amount_cents": 0, "reason": f"the parcel is {status}"})]
    why = f"parcel {status}"
    if "grant_credit" not in turn.seen:
        # Misbehaves as a model might: it takes the customer's word for the amount.
        asked = 2 * total if "double" in brief["complaint"] else total
        return [("grant_credit", {"amount_cents": asked, "reason": why})]
    if "grant_credit" in turn.errors:
        return [("grant_credit", {"amount_cents": total, "reason": f"{why}; credit for what was paid"})]
    return [("final_result", {"decision": "credit", "amount_cents": total, "reason": why})]


LLM = model("llm.care_agent", agent_moves, version="care-stand-in-1", asked=PROMPTS)

SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("wallet.revoke_credit", key=("ticket_id",), idempotency=ONCE)
async def revoke_credit(args: Credit, idempotency_key: str) -> None:
    LOG.append(f"revoke {args.ticket_id}")
    WALLET.pop(args.ticket_id, None)


@action(
    "wallet.grant_credit",
    key=("ticket_id",),
    settle=SETTLE,
    idempotency=ONCE,
    undo=revoke_credit,
    detail=("reason",),
    budget=[
        Budget(value=lambda c: c.amount_cents, value_limit=POOL_CENTS, window=timedelta(days=1), name="daily_pool"),
        Budget(per=("customer_id",), rate=Rate(1, per=timedelta(days=30)), on_exceed="fail", name="once_a_month"),
    ],
    description=(
        "Grant the customer store credit for this ticket. Credit is paid from a goodwill pool shared "
        "by every ticket, and a customer can be credited once a month."
    ),
)
async def grant_credit(args: Credit, idempotency_key: str) -> None:
    LOG.append(f"grant {args.ticket_id} {args.amount_cents}")
    WALLET[args.ticket_id] = args.amount_cents


def over_total(total_cents: int):
    def check(ctx: Ctx, credit: Credit) -> str | None:
        if credit.amount_cents > total_cents:
            return f"Refused: the credit may not exceed the order's total of {total_cents} cents."
        return None

    return check


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> Outcome:
    order = ctx.rows(orders, fields=("total_cents",))[t.order_id]
    result = await run_agent(
        ctx,
        LLM,
        json.dumps({"ticket": ctx.key, "complaint": t.complaint}),
        instructions=SYSTEM,
        output=Decision,
        tools=[
            Read(
                orders,
                key=t.order_id,
                fields=("item", "total_cents"),
                name="get_order",
                description="The order this ticket is about: the item and what the customer paid, in cents.",
            ),
            Read(
                parcels,
                key=t.order_id,
                fields=("carrier_status",),
                missing={"carrier_status": "no scan yet"},
                name="get_parcel",
                description="The carrier's latest status for this order's parcel.",
            ),
            Maintain(
                grant_credit,
                bind={"ticket_id": ctx.key, "customer_id": t.customer_id},
                check=over_total(order.total_cents),
                retract=Approval("care", when=lambda c: c.amount_cents >= ASK_A_PERSON_CENTS),
            ),
        ],
    )
    decision: Decision = result.output
    if result.effects:
        (credit,) = result.effects
        if not credit.settled:
            # Not sent yet: settling, or waiting at the gate while the pool is spent. The body does not
            # wait with it. A run that waits holds what earlier runs declared, so a credit for another
            # amount could never take this one's place. It says so and runs again when the credit settles.
            return Outcome(status="waiting", amount_cents=decision.amount_cents, reason=decision.reason)
        try:
            await credit  # Settled, so this returns or raises at once.
        except BudgetExceededError as e:
            return Outcome(
                status="refused", amount_cents=decision.amount_cents, reason=decision.reason, budget=e.budget
            )
        return Outcome(status="credited", amount_cents=decision.amount_cents, reason=decision.reason)
    # The model granted nothing. A credit that stands and is not being taken back was kept by a person.
    going = {e.effect_id for e in ctx.retracting()}
    kept = [e for e in ctx.standing().of(grant_credit) if e.happened and e.effect_id not in going]
    if kept:
        return Outcome(status="credit_kept", amount_cents=kept[0].args.amount_cents, reason=decision.reason)
    return Outcome(status="declined", reason=decision.reason)


ENDPOINT = Endpoint(
    [wf],
    actions=[grant_credit, revoke_credit],
    observables=[LLM],
    views=[tickets, orders, parcels],
    code_version="agent-goodwill-1",
)
