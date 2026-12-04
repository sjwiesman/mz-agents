"""A helpdesk with customers, tickets and outbound messages, served over MCP.

It stands in for a SaaS helpdesk's MCP server, written with the official MCP
Python SDK. Its state lives in a `Helpdesk` in this process, so the demo can
inspect every ticket and message, and every call the server answered.

    python -m examples.workflows.mcp_helpdesk.server [--port 8931]

serves it at http://127.0.0.1:8931/mcp over Streamable HTTP.

What its tools promise, as a real helpdesk's documentation would:

- `get_customer` and `get_sla` are read-only (`readOnlyHint`).
- `create_ticket` deduplicates by its `idempotency_key` argument: a repeated
  key returns the ticket the first call opened.
- `update_ticket` and `close_ticket` set state, so repeating one is harmless.
- `send_message` sends every call. It takes no idempotency key.
"""

from __future__ import annotations

import argparse
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Literal

import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel

Priority = Literal["low", "normal", "urgent"]
Tier = Literal["standard", "silver", "gold"]


class Customer(BaseModel):
    customer_id: str
    name: str
    tier: Tier
    email: str


class Sla(BaseModel):
    tier: Tier
    first_response_hours: int
    escalate_after_days: int


class Ticket(BaseModel):
    ticket_id: str
    external_ref: str
    customer_id: str
    subject: str
    priority: Priority
    status: Literal["open", "closed"] = "open"
    history: list[str] = []


class Opened(BaseModel):
    ticket_id: str


class Sent(BaseModel):
    message_id: str


@dataclass
class Helpdesk:
    """The helpdesk's records. `calls` holds every tool call the server answered, in order."""

    customers: dict[str, Customer] = field(default_factory=dict)
    slas: dict[str, Sla] = field(default_factory=dict)
    tickets: dict[str, Ticket] = field(default_factory=dict)
    by_key: dict[str, str] = field(default_factory=dict)  # idempotency key -> ticket_id
    messages: list[dict[str, str]] = field(default_factory=list)
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    lose_response: set[str] = field(default_factory=set)  # Tools whose next call writes, then fails.

    def reset(self) -> None:
        """Empties the helpdesk, then adds two customers and the SLA of each tier."""
        for records in (self.tickets, self.by_key, self.messages, self.calls, self.lose_response):
            records.clear()
        self.customers = {
            c.customer_id: c
            for c in [
                Customer(customer_id="cust-1", name="Dana", tier="gold", email="dana@example.com"),
                Customer(customer_id="cust-2", name="Ravi", tier="silver", email="ravi@example.com"),
            ]
        }
        self.slas = {
            s.tier: s
            for s in [
                Sla(tier="standard", first_response_hours=24, escalate_after_days=7),
                Sla(tier="silver", first_response_hours=8, escalate_after_days=5),
                Sla(tier="gold", first_response_hours=2, escalate_after_days=3),
            ]
        }

    def count(self, tool: str) -> int:
        return sum(1 for name, _ in self.calls if name == tool)

    def ticket_for(self, external_ref: str) -> Ticket | None:
        return next((t for t in self.tickets.values() if t.external_ref == external_ref), None)

    def _fail_after_write(self, tool: str) -> None:
        if tool in self.lose_response:
            self.lose_response.discard(tool)
            raise ToolError("gateway timeout")


def build(desk: Helpdesk) -> MCPServer:
    """The MCP server over `desk`."""
    server = MCPServer("helpdesk", log_level="WARNING")
    read_only = ToolAnnotations(read_only_hint=True)

    @server.tool(annotations=read_only)
    def get_customer(customer_id: str) -> Customer:
        """A customer's name, support tier and email address."""
        desk.calls.append(("get_customer", {"customer_id": customer_id}))
        if customer_id not in desk.customers:
            raise ToolError(f"no customer {customer_id}")
        return desk.customers[customer_id]

    @server.tool(annotations=read_only)
    def get_sla(tier: Tier) -> Sla:
        """The support commitments of a tier: hours to first response, and days late before escalating."""
        desk.calls.append(("get_sla", {"tier": tier}))
        return desk.slas[tier]

    @server.tool(annotations=ToolAnnotations(idempotent_hint=True))
    def create_ticket(
        external_ref: str, customer_id: str, subject: str, priority: Priority, idempotency_key: str
    ) -> Opened:
        """Opens a ticket about `external_ref`. A repeated `idempotency_key` returns the ticket it opened."""
        desk.calls.append(("create_ticket", {"external_ref": external_ref, "idempotency_key": idempotency_key}))
        if idempotency_key not in desk.by_key:
            ticket_id = f"T-{100 + len(desk.tickets)}"
            desk.tickets[ticket_id] = Ticket(
                ticket_id=ticket_id,
                external_ref=external_ref,
                customer_id=customer_id,
                subject=subject,
                priority=priority,
                history=[f"opened {priority}"],
            )
            desk.by_key[idempotency_key] = ticket_id
            desk._fail_after_write("create_ticket")
        return Opened(ticket_id=desk.by_key[idempotency_key])

    @server.tool(annotations=ToolAnnotations(idempotent_hint=True))
    def update_ticket(external_ref: str, subject: str, priority: Priority) -> Ticket:
        """Sets the subject and priority of the open ticket about `external_ref`."""
        desk.calls.append(("update_ticket", {"external_ref": external_ref, "priority": priority}))
        t = desk.ticket_for(external_ref)
        if t is None or t.status != "open":
            raise ToolError(f"no open ticket about {external_ref}")
        t.subject, t.priority = subject, priority
        t.history.append(f"priority {priority}")
        return t

    @server.tool(annotations=ToolAnnotations(idempotent_hint=True, destructive_hint=True))
    def close_ticket(ticket_id: str, reason: str) -> Ticket:
        """Closes a ticket. Closing a closed ticket changes nothing."""
        desk.calls.append(("close_ticket", {"ticket_id": ticket_id}))
        t = desk.tickets[ticket_id]
        if t.status == "open":
            t.status = "closed"
            t.history.append(f"closed: {reason}")
        return t

    @server.tool(annotations=ToolAnnotations(idempotent_hint=False))
    def send_message(customer_id: str, subject: str, body: str) -> Sent:
        """Emails a customer. Every call sends a message."""
        desk.calls.append(("send_message", {"customer_id": customer_id, "subject": subject}))
        message_id = f"M-{len(desk.messages) + 1}"
        desk.messages.append({"message_id": message_id, "customer_id": customer_id, "subject": subject, "body": body})
        return Sent(message_id=message_id)

    return server


def serve_in_thread(desk: Helpdesk, port: int = 0) -> str:
    """Serves `desk` over Streamable HTTP from a daemon thread and returns its MCP URL.
    Port 0 picks a free port."""
    server = uvicorn.Server(uvicorn.Config(build(desk).streamable_http_app(), port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True, name="helpdesk-mcp").start()
    deadline = time.monotonic() + 10
    while not server.started:
        if time.monotonic() > deadline:
            raise RuntimeError("the helpdesk MCP server did not start")
        time.sleep(0.02)
    bound = server.servers[0].sockets[0].getsockname()[1]
    return f"http://127.0.0.1:{bound}/mcp"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8931)
    args = parser.parse_args()
    desk = Helpdesk()
    desk.reset()
    print(f"helpdesk MCP server at {serve_in_thread(desk, args.port)}; Ctrl-C stops it")
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
