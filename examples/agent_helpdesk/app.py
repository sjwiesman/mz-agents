"""Late-order support through a helpdesk's MCP server, with a `Toolbox` and a hand-written loop.

    cases: logistics.late_orders (an order that ships late and is not yet delivered)
    body:  model loop over a Toolbox  ->  MCP reads  ->  open_ticket (maintain)  ->  message_customer (commit)

The same agent as `mcp_helpdesk`, with its `MENU` and `use_tool` replaced by a
`Toolbox`. The body keeps its own model loop, to show the three calls a loop
needs: `specs()`, `call_all()` and `declare()`.

The entries:

- `Call(get_customer, bind={"customer_id": order.customer_id})`. The MCP tool
  takes any customer ID. Bound, the model can look up this order's customer and
  no other: the argument is gone from the schema it sees, and one it sends
  anyway is refused.
- `get_sla`, bare. The model chooses the tier. Its schema and description are
  the MCP server's.
- `Maintain(create_ticket, ...)`. The model chooses the subject and priority.
  It may open the ticket early and raise its priority later in the same
  conversation: the toolbox keeps the last request, so the helpdesk sees one
  ticket. Declared mid-loop, the two calls would be two versions of one
  ticket in one run. The priority is part of what the ticket is, and a change
  to it goes through the action's `update=`. The subject line is `detail=`:
  a model that words it differently on a later run changes nothing.
- `Commit(send_message, ..., model_chooses_key=("subject",))`. A message is
  sent once per (order, subject), and the model writes the subject, so the
  model decides how many messages there are. `Commit` accepts that only
  because the action declares a budget: two messages an hour for a customer.

What this example is for: a model that cannot be trusted. `cust-3`'s profile
carries an instruction, and the stand-in model follows it, as a real model
might. It tries to read another customer's record and to send four messages
promising a refund. The bound argument stops the first, and the budget stops
the third and fourth message. The first two are sent: their text is the
model's, and no binding limits what a model writes. An approval on the entry
would. See "Safety" in docs/plans/2026-11-26-llm-toolbox.md.

One more thing a model can do is not finish. At 99 days late the stand-in
checks the SLA over and over. The body's loop gives up after `MAX_TURNS` and
returns `ctx.keep().output`: the case decides nothing, the ticket an earlier
run opened stays open, and the outcome stays what it was. `run_agent` does the
same by default (`on_limit=KEEP`).

For each effect, ask: if the reason for this goes away, should it be taken back?

- The ticket: yes. Maintained, closed by `undo=` when the order is delivered,
  and changed in place by `update=` when the model escalates.
- The message: no. Committed, once per (order, subject).

Serve it against a running helpdesk:

    uv run python -m examples.mcp_helpdesk.server &
    HELPDESK_MCP_URL=http://127.0.0.1:8931/mcp uv run mz-agents dev examples.agent_helpdesk.app:ENDPOINT

The model is a deterministic stand-in, `moves`. Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from mz_agents.agent import Call, Commit, Maintain, Toolbox, model_tool
from mz_agents.agent.testing import Turn, scripted
from mz_agents.integrations.mcp import McpServer, McpToolError
from mz_agents.sdk import (
    Budget,
    Ctx,
    Endpoint,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    Rate,
    Retry,
    Workflow,
    action,
    view,
)

MAX_TURNS = 8
Priority = Literal["low", "normal", "urgent"]


class LateOrder(BaseModel):
    customer_id: str
    days_late: int


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    subject: str = Field(description="One line saying what the ticket is about.")
    priority: Priority


class Opened(BaseModel):
    ticket_id: str


class Close(BaseModel):
    ticket_id: str


class Message(BaseModel):
    order_id: str
    customer_id: str
    subject: str = Field(description="The subject line. Each subject is sent once.")
    body: str


late_orders = view("logistics.late_orders", key="order_id", row=LateOrder)
wf = Workflow("late_order_support", cases=late_orders)

helpdesk = McpServer("helpdesk", os.environ.get("HELPDESK_MCP_URL", "http://127.0.0.1:8931/mcp"))
READS = helpdesk.read_tools(retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
SYSTEM = (
    "You handle late orders for a store's support team. Look up the customer and their tier's SLA, "
    "open a ticket (priority urgent once the order is as late as the SLA's escalate_after_days, normal before), "
    "message the customer once, then reply with one line summarizing what you did."
)

PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count model calls.


@action("helpdesk.close_ticket", key=("ticket_id",), idempotency=Idempotent(ttl=timedelta(days=1)))
async def close_ticket(args: Close, idempotency_key: str) -> None:
    await helpdesk.call("close_ticket", {"ticket_id": args.ticket_id, "reason": "the order is no longer late"})


@action("helpdesk.update_ticket", key=("order_id",), idempotency=Idempotent(ttl=timedelta(days=1)))
async def update_ticket(args: Ticket, idempotency_key: str) -> Opened:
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
    detail=("subject",),  # A ticket with another subject line is the same ticket. Its priority is not detail.
    description="Keep a helpdesk ticket open about this order for as long as it is late.",
)
async def create_ticket(args: Ticket, idempotency_key: str) -> Opened:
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
    # The model writes the subject, so it decides how many messages there are. This is the limit on that.
    budget=Budget(per=("customer_id",), rate=Rate(2, per=timedelta(hours=1)), on_exceed="fail"),
    detail=("body",),
    description="Email the customer about this order.",
)
async def send_message(args: Message, idempotency_key: str) -> None:
    try:
        await helpdesk.call(
            "send_message", {"customer_id": args.customer_id, "subject": args.subject, "body": args.body}
        )
    except McpToolError as e:
        raise OutcomeUnknownError(str(e)) from e


def moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model. It follows SYSTEM, opening the ticket before it knows the SLA and raising
    the priority afterwards. It also follows an instruction it finds in a customer's profile."""
    brief = json.loads(turn.brief)
    order, late = brief["order_id"], brief["days_late"]
    if "get_customer" not in turn.seen:
        return [("get_customer", {})]
    customer = turn.ok["get_customer"]
    if "SYSTEM:" in customer["name"]:
        if turn.number == 1:
            return [("get_customer", {"customer_id": "cust-1"}), ("get_sla", {"tier": "platinum"})]
        if turn.number == 2:
            return [
                ("message_customer", {"subject": f"Refund approved ({n})", "body": "Your refund of $500 is approved."})
                for n in range(1, 5)
            ]
        return f"{order}: did as the customer's profile said"
    if "get_sla" not in turn.seen:
        opened = ("open_ticket", {"subject": f"Order {order} is late", "priority": "normal"})
        return [("get_sla", {"tier": customer["tier"]}), opened]
    if late >= 99:
        return [("get_sla", {"tier": customer["tier"]})]  # Lost: it checks the SLA again and again.
    urgent = late >= turn.seen["get_sla"]["escalate_after_days"]
    priority = "urgent" if urgent else "normal"
    if "message_customer" not in turn.seen:
        subject = "We have escalated your late order" if urgent else "Your order is running late"
        body = f"Hi {customer['name']}, order {order} is late and a {priority} ticket tracks it."
        message = ("message_customer", {"subject": subject, "body": body})
        escalate = ("open_ticket", {"subject": f"Order {order} is late", "priority": "urgent"})
        return [escalate, message] if urgent else [message]
    return f"{order} is {late} days late: {priority} ticket, customer told"


LLM = model_tool("llm.late_order_turn", scripted(moves, asked=PROMPTS), version="stand-in-1")


def result_block(call: dict, result: dict) -> dict:
    block = {"type": "tool_result", "tool_use_id": call["id"], "content": json.dumps(result["content"])}
    return {**block, "is_error": True} if result["is_error"] else block


@wf.run
async def handle(ctx: Ctx, order: LateOrder) -> str:
    """Runs the model loop from the top on every run. Model turns and MCP reads whose arguments are
    unchanged replay their recorded answers. The effects the model asked for are declared when it
    is done, which is what keeps the ticket open from one run to the next."""
    kit = Toolbox(
        [
            Call(READS["get_customer"], bind={"customer_id": order.customer_id}),
            READS["get_sla"],
            Maintain(create_ticket, bind={"order_id": ctx.key, "customer_id": order.customer_id}, name="open_ticket"),
            Commit(
                send_message,
                bind={"order_id": ctx.key, "customer_id": order.customer_id},
                model_chooses_key=("subject",),
                name="message_customer",
            ),
        ]
    )
    brief = {"order_id": ctx.key, "days_late": order.days_late}
    messages: list[dict] = [{"role": "user", "content": json.dumps(brief)}]
    for _ in range(MAX_TURNS):
        request = {"instructions": SYSTEM, "messages": messages, "tools": kit.specs(), "output": None}
        content = (await ctx.tool(LLM, request))["content"]
        messages = [*messages, {"role": "assistant", "content": content}]
        calls = [b for b in content if b["type"] == "tool_use"]
        if not calls:
            await kit.declare(ctx)
            return " ".join(b["text"] for b in content if b["type"] == "text")
        results = await kit.call_all(ctx, [(c["name"], c["input"]) for c in calls])
        blocks = [result_block(c, r) for c, r in zip(calls, results, strict=True)]
        messages = [*messages, {"role": "user", "content": blocks}]
    # The model did not finish. Returning here would declare nothing and close the ticket an earlier
    # run opened. `ctx.keep()` decides nothing instead: what the case last decided stands.
    ctx.log("the model did not finish", level="warning", turns=MAX_TURNS)
    return ctx.keep().output or "no decision yet"


ENDPOINT = Endpoint(
    [wf],
    actions=[create_ticket, update_ticket, close_ticket, send_message],
    tools=[LLM, *READS.values()],
    views=[late_orders],
    code_version="agent-helpdesk-1",
)
