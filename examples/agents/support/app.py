"""Turn a support chat into an offer that stays true while the customer reads it.

The model reads each customer message once and updates a structured need. The
workflow picks the cheapest warehouse that meets the customer's deadline from
live stock and holds that unit. A stock correction moves the hold and the
offer without a model call. Acceptance must name the offer the customer is
looking at now, so a click on a stale offer ships nothing.
"""

import hashlib
import json
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Continue, Ctx, Stop
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent

# The demo runs on a fixed synthetic calendar.
TODAY = "2026-12-14 (Monday)"
DATE = r"^\d{4}-\d{2}-\d{2}$"


class Conversation(BaseModel):
    conversation: str
    order_id: str
    sku: str


class Message(BaseModel):
    conversation: str
    position: int
    body: str


class Need(BaseModel):
    remedy: Literal["replacement", "refund", "undecided"] = "undecided"
    needed_by: str | None = Field(default=None, pattern=DATE)


class Option(BaseModel):
    warehouse: str
    cost_cents: int
    arrives: str


class Want(BaseModel):
    order_id: str
    needed_by: str | None


class Choice(BaseModel):
    option: Option | None = None


class Acceptance(BaseModel):
    fingerprint: str


class Unit(BaseModel):
    order_id: str
    sku: str
    warehouse: str


class Shipment(BaseModel):
    order_id: str
    sku: str
    warehouse: str
    arrives: str


class Terms(BaseModel):
    conversation: str
    kind: Literal["replacement", "refund"]
    warehouse: str | None = None
    arrives: str | None = None


class Offer(BaseModel):
    state: Literal["listening", "offered", "confirmed"]
    need: Need
    terms: Terms | None = None
    fingerprint: str | None = None


app = App("support-chat-1")
conversations = app.view("app.open_conversations", "conversation", Conversation)
messages = app.view("app.messages", "message_id", Message)
options = app.view("app.delivery_options", "position_key", Option)
acceptances = app.view("app.acceptances", "conversation", Acceptance)


@app.observable(version=provider.VERSION, calls=Budget("support_chat", 4, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


listener = Agent(
    "listener",
    model,
    Message,
    Need,
    "Update what a customer wants from their latest support chat message. Keep the current request unless the "
    "message changes it. needed_by is the last date the item can arrive, in YYYY-MM-DD, or null without a deadline. "
    "Use undecided when the customer has not asked for a replacement or a refund.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[listener])
async def interpret(ctx: Ctx, message: Message, current: Need) -> Need:
    prompt = json.dumps({"today": TODAY, "current": current.model_dump(), "message": message.body})
    return (await run_agent(ctx, listener, prompt, bindings=message)).output


async def listen(ctx: Ctx, i: int, need: Need, conversation: str) -> Continue[Need] | Stop[Need]:
    message = ctx.rows(messages).get(f"{conversation}/{i + 1}")
    if message is None:
        return Stop(need)
    # Each message is interpreted once. Live stock never reaches the model.
    return Continue(await ctx.step(interpret, message, need))


async def pick(ctx: Ctx, i: int, choice: Choice, want: Want) -> Continue[Choice] | Stop[Choice]:
    option = ctx.rows(options).get(f"{want.order_id}/{i + 1}")
    if option is None:
        return Stop(choice)
    if want.needed_by is None or option.arrives <= want.needed_by:
        return Stop(Choice(option=option))
    return Continue(choice)


@app.action(key=lambda unit: unit.order_id)
async def reserve(unit: Unit) -> Unit:
    print("Reserve replacement", unit.sku, "in", unit.warehouse)
    return unit


@reserve.update
async def move(previous: Unit, unit: Unit) -> Unit:
    print("Move reservation from", previous.warehouse, "to", unit.warehouse)
    return unit


@reserve.undo
async def unreserve(unit: Unit) -> None:
    print("Release reservation in", unit.warehouse)


@app.action(key=lambda shipment: shipment.order_id)
async def ship(shipment: Shipment) -> Shipment:
    print("Ship replacement from", shipment.warehouse, "arriving", shipment.arrives)
    return shipment


@app.action(key=str)
async def refund(order_id: str) -> str:
    print("Refund", order_id)
    return order_id


@app.workflow(
    over=conversations,
    reads=[messages, options, acceptances],
    calls=[interpret],
    loops=[listen, pick],
    maintain=[reserve],
    commit=[reserve, ship, refund],
)
async def assist(ctx: Ctx, chat: Conversation) -> Offer:
    need = await ctx.loop("messages", init=Need(), inputs=chat.conversation, transition=listen)
    if need.remedy == "undecided":
        return Offer(state="listening", need=need)

    unit = None
    terms = Terms(conversation=chat.conversation, kind="refund")
    if need.remedy == "replacement":
        want = Want(order_id=chat.order_id, needed_by=need.needed_by)
        choice = await ctx.loop("warehouses", init=Choice(), inputs=want, transition=pick)
        if choice.option is not None:
            unit = Unit(order_id=chat.order_id, sku=chat.sku, warehouse=choice.option.warehouse)
            terms = Terms(
                conversation=chat.conversation,
                kind="replacement",
                warehouse=choice.option.warehouse,
                arrives=choice.option.arrives,
            )

    # The customer accepts these exact terms. Any change to them needs a new click.
    fingerprint = hashlib.sha256(terms.model_dump_json().encode()).hexdigest()
    accepted = ctx.rows(acceptances).get(chat.conversation)
    if accepted is None or accepted.fingerprint != fingerprint:
        if unit is not None:
            await ctx.maintain(reserve, unit)
        return Offer(state="offered", need=need, terms=terms, fingerprint=fingerprint)

    if unit is None:
        await ctx.commit(refund, chat.order_id)
    else:
        # Promote the exact held unit before the warehouse ships it.
        await ctx.commit(reserve, unit)
        await ctx.commit(
            ship, Shipment(order_id=unit.order_id, sku=unit.sku, warehouse=unit.warehouse, arrives=str(terms.arrives))
        )
    return Offer(state="confirmed", need=need, terms=terms, fingerprint=fingerprint)
