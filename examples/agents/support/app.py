"""Answer billing tickets. One agent sorts them and another one pays refunds.

The refund agent never sees a balance and cannot name another customer. A card that rejects a
refund makes it offer credit. Each team has its own token budget, and a ticket over budget waits.
"""

from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from examples.agents.support.script import reply
from mz_workflows import App, Ctx, EffectFailed, Live, ReadCtx
from mz_workflows.agents import AgentStopped, ToolError, Turn


class Ticket(BaseModel):
    id: str
    team: str
    order_id: str
    text: str


class Order(BaseModel):
    id: str
    cents: int
    card: str


class Team(BaseModel):
    team: str
    tokens: Live


class Payment(BaseModel):
    ticket: str
    order_id: str
    card: str
    cents: int


class Claim(BaseModel):
    ticket: str
    order_id: str


class Kind(BaseModel):
    kind: Literal["refund", "other"]


class Outcome(BaseModel):
    settled_by: Literal["card", "credit", "nothing"]


class Case(BaseModel):
    ticket: str
    reason: str


app = App("support-1")
tickets = app.view("app.tickets", "id", Ticket)
orders = app.view("app.orders", "id", Order)
teams = app.view("app.teams", "team", Team)
tokens = app.pool("tokens", over=teams, limit="tokens")
refunded = app.pool("refunded", limit=1)


def within_budget(turn: Turn):
    yield tokens.take(turn.account, turn.bound, estimate=True)


model = app.model("model", provider.adapter(reply), rules=within_budget)


# One ticket can claim an order, for a refund or for credit. The claim is permanent, because the
# payment is.
@app.allocation(key=lambda c: c.ticket)
def claim(c: Claim):
    yield refunded.take(c.order_id, 1)


@app.action(key=lambda p: p.ticket)
async def refund(p: Payment) -> str:
    print("Refund", p.cents, "cents to card", p.card)
    if p.card == "closed":
        raise EffectFailed("The card is closed")
    return f"refund-{p.order_id}"


@app.action(key=lambda p: p.ticket)
async def credit(p: Payment) -> str:
    print("Credit", p.cents, "cents to the account of", p.order_id)
    return f"credit-{p.order_id}"


@app.action(key=lambda case: case.ticket)
async def escalate(case: Case) -> Case:
    print("Escalate", case.ticket, case.reason)
    return case


@escalate.undo
async def close(case: Case) -> None:
    print("Close", case.ticket)


def payment(ctx: ReadCtx, case: Ticket, cents: int) -> Payment:
    order = ctx.read(orders, case.order_id)
    if order is None:
        raise ToolError("The ticket names no known order.")
    if not 0 < cents <= order.cents:
        raise ToolError(f"The order was for {order.cents} cents. Refund at most that.")
    return Payment(ticket=case.id, order_id=order.id, card=order.card, cents=cents)


@app.tool(uses=[orders], commit=[claim, refund])
async def refund_card(ctx: Ctx, case: Ticket, cents: int) -> str:
    """Refund the customer's card. This is final."""
    target = payment(ctx, case, cents)
    await ctx.commit(claim, Claim(ticket=case.id, order_id=target.order_id))
    return await ctx.commit(refund, target)


@app.tool(uses=[orders], commit=[claim, credit])
async def give_credit(ctx: Ctx, case: Ticket, cents: int) -> str:
    """Put credit on the customer's account. Use this only if the card cannot be refunded. This is final."""
    target = payment(ctx, case, cents)
    await ctx.commit(claim, Claim(ticket=case.id, order_id=target.order_id))
    return await ctx.commit(credit, target)


sorter = app.agent(
    "sorter",
    case=Ticket,
    model=model,
    output=Kind,
    instructions="Is this customer asking for money back?",
    account=lambda ticket: ticket.team,
)
refunds = app.agent(
    "refunds",
    case=Ticket,
    model=model,
    output=Outcome,
    instructions="Refund what the customer is owed. Try the card first.",
    tools=[refund_card, give_credit],
    account=lambda ticket: ticket.team,
)


@app.workflow(over=tickets, uses=[sorter, refunds], maintain=[escalate], commit=[claim, refund, credit])
async def handle(ctx: Ctx, ticket: Ticket) -> str:
    try:
        if (await ctx.call(sorter, ticket, ticket.text)).output.kind == "other":
            await ctx.maintain(escalate, Case(ticket=ticket.id, reason="not a refund"))
            return "with a person"
        return (await ctx.call(refunds, ticket, ticket.text)).output.settled_by
    except AgentStopped as exc:
        await ctx.maintain(escalate, Case(ticket=ticket.id, reason=str(exc)))
        return "with a person"
