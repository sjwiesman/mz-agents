"""Late-order support through a helpdesk's MCP server.

    cases: logistics.late_orders (an order that ships late and is not yet delivered)
    body:  model loop  ->  MCP reads (ctx.observe)  ->  open_ticket (maintain)  ->  message_customer (commit)

Each late order is a case. A model works it with tools, and the body decides
what backs each one. A tool that only reads is backed by an observation; a tool
that changes something is backed by an action. Here the model's menu has two
reads served by the helpdesk's MCP server (`get_customer`, `get_sla`) and two
effects the body owns (`open_ticket`, `message_customer`), which call the same
server from actions.

The MCP reads are observations that `McpServer.observations` declares from the
server's tool listing when this module is imported, so the server must be up
before the endpoint starts. Their answers are recorded per case by arguments: a
later run that asks the same thing reads the record and the server hears
nothing. An observation's version carries a digest of its MCP tool's schemas, so
a server that changes what a tool takes or returns gets asked again. The model
sees the tool menu as an argument too, so a changed menu asks the model again as
well.

How the body classifies what the model asks for. A name in `READS` is a read: it
may run more than once, so `ctx.observe` makes it and records the answer.
`open_ticket` and `message_customer` declare effects on the case's own order and
return that the effect is requested; the model chooses the subject, priority
and body, and the body supplies the order and the customer. The model never
sees the raw MCP effect tools.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The ticket: yes. It tracks a late order, so when the order is delivered the
  ticket is closed through `close_ticket`, an MCP tool, as the action's `undo=`.
  It is maintained, with `update=` changing its priority in place when the
  model escalates. The helpdesk deduplicates `create_ticket` by an
  `idempotency_key` argument, so the action is `Idempotent` and a call whose
  answer was lost is retried with the same key.
- The message: no. Once sent it is a fact. It is committed, once per
  (order, subject). `send_message` takes no idempotency key, so the action is
  `NotIdempotent`: the gate sends it at most once, and a call whose outcome is
  unknown goes to an operator instead of being retried.

Serve it against a running helpdesk:

    uv run python -m examples.mcp_helpdesk.server &
    HELPDESK_MCP_URL=http://127.0.0.1:8931/mcp uv run mz-agents dev examples.mcp_helpdesk.app:ENDPOINT

The model is a deterministic stand-in, `stand_in`. For a real one, call a model
SDK from `turn` instead, passing it SYSTEM and the menu.

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel

from mz_agents.integrations.mcp import McpServer, McpToolError
from mz_agents.sdk import (
    Ctx,
    Endpoint,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    Retry,
    Workflow,
    action,
    observation,
    view,
)

MAX_TURNS = 8
Priority = Literal["low", "normal", "urgent"]


class LateOrder(BaseModel):
    customer_id: str
    days_late: int


class TicketChoice(BaseModel):
    """What the model decides about a ticket."""

    subject: str
    priority: Priority


class MessageChoice(BaseModel):
    """What the model decides to tell the customer."""

    subject: str
    body: str


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    subject: str
    priority: Priority


class Opened(BaseModel):
    ticket_id: str


class Close(BaseModel):
    ticket_id: str


class Message(BaseModel):
    order_id: str
    customer_id: str
    subject: str
    body: str


late_orders = view("logistics.late_orders", key="order_id", row=LateOrder)
wf = Workflow("late_order_support", cases=late_orders)

helpdesk = McpServer("helpdesk", os.environ.get("HELPDESK_MCP_URL", "http://127.0.0.1:8931/mcp"))
READS = helpdesk.observations(retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
MENU = [
    *({"name": n, "description": t.spec.description, "input_schema": t.spec.input_schema} for n, t in READS.items()),
    {
        "name": "open_ticket",
        "description": "Keep a helpdesk ticket open about this order for as long as it is late.",
        "input_schema": TicketChoice.model_json_schema(),
    },
    {
        "name": "message_customer",
        "description": "Email the customer about this order. Each subject is sent once.",
        "input_schema": MessageChoice.model_json_schema(),
    },
]
SYSTEM = (
    "You handle late orders for a store's support team. Look up the customer and their tier's SLA, "
    "open a ticket (priority urgent once the order is as late as the SLA's escalate_after_days, normal before), "
    "message the customer once, then reply with one line summarizing what you did."
)

PROMPTS: list[list[dict]] = []  # Every transcript the model was asked, so the demo can count model calls.


@action("helpdesk.close_ticket", key=("ticket_id",), idempotency=Idempotent(ttl=timedelta(days=1)))
async def close_ticket(args: Close, idempotency_key: str) -> None:
    """Closing is idempotent on the helpdesk's side, so the key is not passed."""
    await helpdesk.call("close_ticket", {"ticket_id": args.ticket_id, "reason": "the order is no longer late"})


@action("helpdesk.update_ticket", key=("order_id",), idempotency=Idempotent(ttl=timedelta(days=1)))
async def update_ticket(args: Ticket, idempotency_key: str) -> Opened:
    """Returns the ticket as `create_ticket` does: the updated effect's result is what its undo is built from."""
    ticket = await helpdesk.call(
        "update_ticket", {"external_ref": args.order_id, "subject": args.subject, "priority": args.priority}
    )
    return Opened(ticket_id=ticket["ticket_id"])


@action(
    "helpdesk.create_ticket",
    key=("order_id",),
    settle=timedelta(seconds=1),
    idempotency=Idempotent(ttl=timedelta(days=1)),
    retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)),
    undo=close_ticket,
    undo_args=lambda t, opened: Close(ticket_id=opened.ticket_id),
    update=update_ticket,
)
async def create_ticket(args: Ticket, idempotency_key: str) -> Opened:
    """An MCP error result does not say whether the ticket was opened. The helpdesk
    deduplicates by key, so the attempt is marked unknown and retried with the same key."""
    try:
        opened = await helpdesk.call(
            "create_ticket",
            {
                "external_ref": args.order_id,
                "customer_id": args.customer_id,
                "subject": args.subject,
                "priority": args.priority,
                "idempotency_key": idempotency_key,
            },
        )
    except McpToolError as e:
        raise OutcomeUnknownError(str(e)) from e
    return Opened.model_validate(opened)


@action(
    "helpdesk.send_message",
    key=("order_id", "subject"),
    settle=timedelta(seconds=1),
    idempotency=NotIdempotent(),
)
async def send_message(args: Message, idempotency_key: str) -> None:
    """`send_message` cannot take the key. NotIdempotent: an MCP error result is an unknown outcome."""
    try:
        await helpdesk.call(
            "send_message", {"customer_id": args.customer_id, "subject": args.subject, "body": args.body}
        )
    except McpToolError as e:
        raise OutcomeUnknownError(str(e)) from e


def stand_in(transcript: list[dict]) -> list[dict]:
    """A stand-in model: follows SYSTEM deterministically, one tool call per turn, reading
    tool results the way a real model would. Returns the assistant turn's content blocks."""
    PROMPTS.append(transcript)
    brief = json.loads(transcript[0]["content"])
    names = {b["id"]: b["name"] for m in transcript if m["role"] == "assistant" for b in m["content"] if "id" in b}
    seen = {
        names[b["tool_use_id"]]: json.loads(b["content"])
        for m in transcript
        if m["role"] == "user" and isinstance(m["content"], list)
        for b in m["content"]
    }
    turn = len(names)

    def use(name: str, **arguments: Any) -> list[dict]:
        return [{"type": "tool_use", "id": f"call_{turn}", "name": name, "input": arguments}]

    if "get_customer" not in seen:
        return use("get_customer", customer_id=brief["customer_id"])
    customer = seen["get_customer"]
    if "get_sla" not in seen:
        return use("get_sla", tier=customer["tier"])
    urgent = brief["days_late"] >= seen["get_sla"]["escalate_after_days"]
    priority = "urgent" if urgent else "normal"
    if "open_ticket" not in seen:
        return use("open_ticket", subject=f"Order {brief['order_id']} is late", priority=priority)
    if "message_customer" not in seen:
        subject = "We have escalated your late order" if urgent else "Your order is running late"
        body = f"Hi {customer['name']}, order {brief['order_id']} is late and a {priority} ticket tracks it."
        return use("message_customer", subject=subject, body=body)
    text = f"{brief['order_id']} is {brief['days_late']} days late: {priority} ticket, customer told"
    return [{"type": "text", "text": text}]


@observation("llm.late_order_turn", version="stand-in-1")
async def turn(transcript: list[dict], menu: list[dict]) -> list[dict]:
    """The model, asked through an observation: one assistant turn's content blocks. The menu is an
    argument so that a changed tool listing asks again; the stand-in ignores it."""
    return stand_in(transcript)


async def use_tool(ctx: Ctx, order: LateOrder, call: dict) -> dict:
    """Runs one tool call the model asked for and returns its tool_result block. A read is made as an
    observation; an effect is declared as an action."""
    name, arguments = call["name"], call["input"]
    if name in READS:
        content = await ctx.observe(READS[name], arguments)
    elif name == "open_ticket":
        ctx.maintain(create_ticket, Ticket(order_id=ctx.key, customer_id=order.customer_id, **arguments))
        content = "Ticket requested."
    elif name == "message_customer":
        ctx.commit(send_message, Message(order_id=ctx.key, customer_id=order.customer_id, **arguments))
        content = "Message requested."
    else:
        content = f"unknown tool {name}"
    return {"type": "tool_result", "tool_use_id": call["id"], "content": json.dumps(content)}


@wf.run
async def handle(ctx: Ctx, order: LateOrder) -> str:
    """Runs the model loop from the top on every run. Model turns and MCP reads whose
    arguments are unchanged replay their recorded answers, and every effect the
    loop reaches is declared again, which is what keeps the ticket open."""
    brief = {"order_id": ctx.key, "customer_id": order.customer_id, "days_late": order.days_late}
    transcript: list[dict] = [{"role": "user", "content": json.dumps(brief)}]
    for _ in range(MAX_TURNS):
        content = await ctx.observe(turn, transcript, MENU)
        transcript.append({"role": "assistant", "content": content})
        calls = [b for b in content if b["type"] == "tool_use"]
        if not calls:
            return " ".join(b["text"] for b in content if b["type"] == "text")
        results = [await use_tool(ctx, order, c) for c in calls]
        transcript.append({"role": "user", "content": results})
    return "gave up: too many model turns"


ENDPOINT = Endpoint(
    [wf],
    actions=[create_ticket, update_ticket, close_ticket, send_message],
    observations=[turn, *READS.values()],
    views=[late_orders],
    code_version="mcp-helpdesk-1",
)
