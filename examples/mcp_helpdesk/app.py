"""Late-order support through a helpdesk's MCP server.

    cases: logistics.late_orders (an order that ships late and is not yet delivered)
    body:  model loop  ->  MCP reads (ctx.tool)  ->  open_ticket (maintain)  ->  message_customer (commit)

Each late order is a case. A model works it with tools: two reads served by the
helpdesk's MCP server (`get_customer`, `get_sla`) and two effects the body owns
(`open_ticket`, `message_customer`), which call the same server from actions.

The MCP reads are `@tool`s that `McpServer.read_tools` declares from the
server's tool listing when this module is imported, so the server must be up
before the endpoint starts. Their answers are recorded per case by arguments: a
later run that asks the same thing reads the record and the server hears
nothing. A read tool's version carries a digest of its MCP schemas, so a server
that changes what a tool takes or returns gets asked again. The model sees the
tool menu as an argument too, so a changed menu asks the model again as well.

How the body classifies what the model asks for. A name in `READS` is a read: it
may run more than once, so `ctx.tool` calls it and records the answer. A name in
`EFFECTS` is an intent the body turns into an effect; the model chooses its
subject and priority, and the body supplies the order, the customer and the
idempotency key, which it never takes from the model. The model never sees the
raw MCP effect tools. Anything else is answered with an error.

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

The model is a deterministic stand-in. With MZ_AGENTS_EXAMPLE_MODEL=anthropic,
`turn` asks Claude through the Anthropic Python SDK instead (install
`anthropic` and set its credentials).

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, ValidationError

from mz_agents.integrations.mcp import McpServer, McpToolError
from mz_agents.sdk import (
    Ctx,
    Endpoint,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    Retry,
    ToolError,
    Workflow,
    action,
    tool,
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
READS = helpdesk.read_tools(retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
EFFECTS: dict[str, tuple[type[BaseModel], str]] = {
    "open_ticket": (TicketChoice, "Keep a helpdesk ticket open about this order for as long as it is late."),
    "message_customer": (MessageChoice, "Email the customer about this order. Each subject is sent once."),
}
MENU = [
    *(
        {"name": n, "description": t.spec.description or "", "input_schema": t.spec.input_schema}
        for n, t in READS.items()
    ),
    *({"name": n, "description": d, "input_schema": m.model_json_schema()} for n, (m, d) in EFFECTS.items()),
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
        if not b.get("is_error")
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


if os.environ.get("MZ_AGENTS_EXAMPLE_MODEL") == "anthropic":
    import anthropic

    from mz_agents.sdk import PermanentError

    claude = anthropic.AsyncAnthropic()

    @tool("llm.late_order_turn", version="opus-5-5.1")
    async def turn(transcript: list[dict], menu: list[dict]) -> list[dict]:
        """One model turn: the assistant's content blocks, thinking blocks included, so
        the next turn can send them back unchanged."""
        response = await claude.beta.messages.create(
            model="claude-opus-5-5",
            max_tokens=16000,
            system=SYSTEM,
            messages=transcript,
            tools=menu,
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
        )
        if response.stop_reason == "refusal":
            raise PermanentError("the model declined")
        return [block.model_dump(mode="json", exclude_none=True) for block in response.content]

else:

    @tool("llm.late_order_turn", version="fake-1")
    async def turn(transcript: list[dict], menu: list[dict]) -> list[dict]:
        """The model, called through a tool. The menu is an argument so that a changed
        tool listing asks again; the stand-in ignores it."""
        return stand_in(transcript)


async def use_tool(ctx: Ctx, order: LateOrder, declared: set[str], call: dict) -> dict:
    """Runs one tool call the model asked for and returns its tool_result block."""
    name, arguments = call["name"], call["input"]

    def result(content: Any, error: bool = False) -> dict:
        return {"type": "tool_result", "tool_use_id": call["id"], "content": json.dumps(content), "is_error": error}

    if name in READS:
        if name == "get_customer" and arguments.get("customer_id") != order.customer_id:
            return result("only this order's customer can be looked up", error=True)
        try:
            return result(await ctx.tool(READS[name], arguments))
        except ToolError as e:
            return result(str(e), error=True)
    if name not in EFFECTS:
        return result(f"unknown tool {name}", error=True)
    try:
        choice = EFFECTS[name][0].model_validate(arguments)
    except ValidationError as e:
        return result(str(e), error=True)
    if name in declared:
        return result(f"{name} was already used for this order", error=True)
    declared.add(name)
    if isinstance(choice, TicketChoice):
        ctx.maintain(create_ticket, Ticket(order_id=ctx.key, customer_id=order.customer_id, **choice.model_dump()))
        return result(f"a {choice.priority} ticket stays open while the order is late")
    assert isinstance(choice, MessageChoice)
    ctx.commit(send_message, Message(order_id=ctx.key, customer_id=order.customer_id, **choice.model_dump()))
    return result("the message will be sent once")


@wf.run
async def handle(ctx: Ctx, order: LateOrder) -> str:
    """Runs the model loop from the top on every run. Model turns and MCP reads whose
    arguments are unchanged replay their recorded answers, and every effect the
    loop reaches is declared again, which is what keeps the ticket open."""
    brief = {"order_id": ctx.key, "customer_id": order.customer_id, "days_late": order.days_late}
    transcript: list[dict] = [{"role": "user", "content": json.dumps(brief)}]
    declared: set[str] = set()
    for _ in range(MAX_TURNS):
        content = await ctx.tool(turn, transcript, MENU)
        transcript.append({"role": "assistant", "content": content})
        calls = [b for b in content if b["type"] == "tool_use"]
        if not calls:
            return " ".join(b["text"] for b in content if b["type"] == "text")
        results = [await use_tool(ctx, order, declared, c) for c in calls]
        transcript.append({"role": "user", "content": results})
    return "gave up: too many model turns"


ENDPOINT = Endpoint(
    [wf],
    actions=[create_ticket, update_ticket, close_ticket, send_message],
    tools=[turn, *READS.values()],
    views=[late_orders],
    code_version="mcp-helpdesk-1",
)
