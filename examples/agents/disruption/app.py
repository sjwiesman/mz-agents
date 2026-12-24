"""Negotiate with a supplier who cannot deliver, and find another source for every order it affects.

The supplier writes free text. So do the contracts and the engineering notes. The model works out
what they mean together, asks the supplier for what it needs to know, and picks a source for each
order. A run that waits for an answer ends. It goes on from the same turn when the answer comes,
and keeps what it held and sent.

The ledger bounds what a misreading can do. An order gets one source. No source gives out more than
was confirmed, and the broker is only used within the budget.
"""

import itertools
from collections import Counter
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.disruption.cases import Source
from examples.agents.disruption.script import reply
from examples.agents.disruption.world import deliver, order_desk
from mz_workflows import App, Ctx, Live, ReadCtx, require
from mz_workflows.agents import Limits, ToolError


class Disruption(BaseModel):
    id: str
    part: str
    today: str
    message: str


class Order(BaseModel):
    id: str
    customer: str
    units: int
    due: str
    contract: str


class Orders(BaseModel):
    id: str
    orders: list[Order]


class Note(BaseModel):
    part: str
    text: str


class Broker(BaseModel):
    id: str
    units: Live
    cents: Live
    budget: Live
    arrives: str


class Mail(BaseModel):
    id: str  # case/message it answers
    message: str
    question: str
    text: str


class Email(BaseModel):
    case: str
    reply_to: str
    text: str


class Purchase(BaseModel):
    case: str
    source: Literal["original", "alternative"]
    units: int = Field(gt=0)


class Assignment(BaseModel):
    case: str
    order: str
    source: Source
    units: int


class Combination(BaseModel):
    sources: dict[str, Source]
    get: dict[Source, int]


class Unfilled(BaseModel):
    order: str
    reason: str


class Plan(BaseModel):
    status: Literal["waiting for the supplier", "done"] = Field(
        description="Waiting only if an email of yours has no answer yet"
    )
    unfilled: list[Unfilled] = Field(description="Orders without a source, and why")


app = App("disruption-1")
disruptions = app.view("app.disruptions", "id", Disruption)
affected = app.view("app.affected_orders", "id", Orders)
notes = app.view("app.engineering_notes", "part", Note)
brokers = app.view("app.broker_offers", "id", Broker)
mail = app.view("app.mail", "id", Mail)
model = app.model("model", provider.adapter(reply))

NO_LIMIT = 10**9
broker_stock = app.pool("broker_stock", over=brokers, limit="units")
budget = app.pool("budget", over=brokers, limit="budget")
bought = app.counter("bought")
assigned = app.pool("assigned", limit=NO_LIMIT)
sourced = app.pool("sourced", limit=1)


@app.action(key=lambda email: f"{email.case}/{email.reply_to}")
async def send(email: Email) -> str:
    print(f"  To the supplier of {email.case}: {email.text}")
    deliver(email.case, email.reply_to, email.text)
    return "Sent."


def one_purchase(p: Purchase):
    yield require(bought.count(f"{p.case}/{p.source}") <= 0)
    yield bought.add(f"{p.case}/{p.source}", p.units, when="done")


# The key has the units, so a refused purchase can be tried again with fewer.
@app.action(key=lambda p: f"{p.case}/{p.source}/{p.units}", rules=one_purchase)
async def purchase(p: Purchase) -> str:
    return order_desk(p.case, p.source, p.units)


# A broker order takes its stock and money here, in one hold. If it relied on a separate reservation, a
# rerun could drop the reservation and leave the order standing, because rules are tested once.
@app.allocation(key=lambda a: f"{a.case}/{a.order}/{a.source}")
def assign(a: Assignment):
    if a.source == "broker":
        yield broker_stock.take(a.case, a.units)
        yield budget.take(a.case, brokers.live(a.case).cents * a.units)
    else:
        # A purchase is a commit, so what it confirmed never goes away.
        supply = f"{a.case}/{a.source}"
        yield require(assigned.used(supply) + a.units <= bought.count(supply))
        yield assigned.take(supply, a.units)
    yield sourced.take(f"{a.case}/{a.order}", 1)


@app.tool(uses=[affected])
def read_orders(ctx: ReadCtx, case: Disruption) -> list[Order]:
    """Read the customer orders that need this part, with what each contract says."""
    found = ctx.read(affected, case.id)
    return found.orders if found else []


@app.tool(uses=[notes])
def read_engineering_notes(ctx: ReadCtx, case: Disruption) -> str:
    """Read what our engineers know about this part and its alternative."""
    note = ctx.read(notes, case.part)
    return note.text if note else "There are no notes."


@app.tool(uses=[brokers])
def read_broker_offer(ctx: ReadCtx, case: Disruption) -> dict[str, int | str]:
    """Look up the original part at a broker: units in stock, cents for each unit, arrival, and our budget in cents."""
    offer = ctx.read(brokers, case.id)
    if offer is None:
        raise ToolError("No broker has this part.")
    return {
        "part": f"{case.part}, original, the revision on every purchase order",
        "units": offer.units,
        "cents": offer.cents,
        "arrives": offer.arrives,
        "budget": offer.budget,
        "most_we_can_afford": offer.budget // offer.cents,
    }


@app.tool(uses=[mail], commit=[send])
async def email_supplier(ctx: Ctx, case: Disruption, reply_to: str, text: str) -> dict[str, str]:
    """Answer a message of the supplier. You get one email for each message, so ask everything at once.

    reply_to is the id of the latest message. The result is the supplier's answer with its own id. If there is
    none yet, do what you can without it and end your run as waiting. You go on from here once it arrives.
    """
    # A run that starts over can word its email differently. An answered email is not sent again.
    answer = ctx.read(mail, f"{case.id}/{reply_to}")
    if answer is None:
        await ctx.commit(send, Email(case=case.id, reply_to=reply_to, text=text))
        return {"status": "Sent. No answer yet."}
    return {
        "status": "Answered. Nothing is pending, so finish the job with what you know.",
        "message_id": answer.message,
        "you_wrote": answer.question,
        "answer": answer.text,
    }


@app.tool(uses=[affected])
def best_combination(
    ctx: ReadCtx, case: Disruption, available: dict[Source, int], acceptable: dict[str, list[Source]]
) -> Combination:
    """Work out which source should fill which order, to fill the most units.

    available is the most units each source can give. acceptable lists the sources that suit each order. The answer
    has the source of each order that can be filled, and how many units to get from each source.
    """
    found = ctx.read(affected, case.id)
    units = {order.id: order.units for order in found.orders} if found else {}
    if unknown := set(acceptable) - set(units):
        raise ToolError(f"There are no orders {sorted(unknown)}.")
    top: tuple[int, dict[str, Source], dict[Source, int]] = (0, {}, {})
    for choice in itertools.product(*((None, *sources) for sources in acceptable.values())):
        sources = {order: source for order, source in zip(acceptable, choice, strict=True) if source}
        need: Counter[Source] = Counter()
        for order, source in sources.items():
            need[source] += units[order]
        if need.total() > top[0] and all(need[source] <= available.get(source, 0) for source in need):
            top = need.total(), sources, dict(need)
    return Combination(sources=top[1], get=top[2])


@app.tool(commit=[purchase])
async def buy_from_supplier(ctx: Ctx, case: Disruption, source: Literal["original", "alternative"], units: int) -> str:
    """Buy the original or the alternative part from the supplier. This is final, once for each of the two.

    Buy only what the supplier offered and only as many as you will assign.
    """
    return await ctx.commit(purchase, Purchase(case=case.id, source=source, units=units))


@app.tool(uses=[affected], maintain=[assign])
async def assign_order(ctx: Ctx, case: Disruption, order: str, source: Source) -> str:
    """Fill a whole order from one source. This holds the units and the money at the broker. The other two
    sources need that many units that you bought and did not assign yet.

    You cannot change it later in this run, so decide on all the orders first.
    """
    found = ctx.read(affected, case.id)
    units = next((o.units for o in found.orders if o.id == order), None) if found else None
    if units is None:
        raise ToolError(f"There is no order {order}.")
    await ctx.maintain(assign, Assignment(case=case.id, order=order, source=source, units=units))
    return f"{order} gets {units} from {source}."


negotiator = app.agent(
    "negotiator",
    over=disruptions,
    prompt=lambda d: f"Today is {d.today}. The supplier of {d.part} wrote this (message M0):\n\n{d.message}",
    model=model,
    output=Plan,
    instructions="""A supplier cannot deliver a part as planned. Get as many units as possible to our customers \
without breaking a contract. An order is filled completely from one source or not at all.

1. Read the orders, the engineering notes and the broker's offer.
2. Email the supplier once before you buy anything. Ask for the most they can ship of the original and when, for \
the quantity and arrival of the alternative, and for every fact that decides whether it is suitable. Ask for anything \
they could do to make it suitable. Say briefly why it matters to you. Stay under 100 words. \
End your run as waiting until they answer. What they leave out after that, they do not know, so decide without it.
3. Decide for each order which sources are acceptable, by these rules:
   - The original suits everyone. The broker sells the same genuine part, so it suits everyone too, unless the \
contract demands buying from the manufacturer.
   - The alternative suits an order if the contract accepts changes or equivalents, or does not care about the \
difference, and nothing in the notes or the customer's use speaks against it. A condition in the notes counts as met \
once the supplier confirms it. You need no further proof.
   - It does not suit an order whose contract forbids changes, or whose use the difference would harm.
   - The units must arrive by the due date.
4. Ask for the best combination, then buy and assign exactly that. Then report. Leave an order unfilled \
rather than break its contract.""",
    tools=[
        read_orders,
        read_engineering_notes,
        read_broker_offer,
        email_supplier,
        best_combination,
        buy_from_supplier,
        assign_order,
    ],
    maintain=[assign],
    commit=[send, purchase],
    limits=Limits(turns=24, calls=40),
)
