"""Four stories of late-order support through a helpdesk's MCP server, narrated and checked.

python -m examples.mcp_helpdesk.demo [--keep]

The demo serves the helpdesk's MCP server from this process before it imports
the app, which lists the server's tools at import.
"""

from __future__ import annotations

import asyncio
import importlib
import os
from types import ModuleType

from examples.harness import Demo, main, running_demo
from examples.mcp_helpdesk.server import Helpdesk, serve_in_thread

SETUP = """
CREATE SCHEMA logistics;
CREATE TABLE logistics.shipments (order_id text, customer_id text, days_late int, delivered bool);
CREATE VIEW logistics.late_orders AS
    SELECT order_id, customer_id, days_late FROM logistics.shipments WHERE days_late > 0 AND NOT delivered;
"""

DESK = Helpdesk()
_served: list[str] = []


def load_app() -> ModuleType:
    """Serves the helpdesk once per process, then imports the app against it."""
    if not _served:
        _served.append(serve_in_thread(DESK))
        os.environ["HELPDESK_MCP_URL"] = _served[0]
    app = importlib.import_module("examples.mcp_helpdesk.app")
    assert app.helpdesk.server == _served[0], "the app was imported before the demo served the helpdesk"
    return app


def mcp_calls(tool: str) -> int:
    return DESK.count(tool)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app = load_app()
    DESK.reset()
    app.PROMPTS.clear()
    async with running_demo("mcp_helpdesk", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        try:
            await stories(demo, app, time_scale)
        finally:
            await app.helpdesk.aclose()


async def stories(demo: Demo, app: ModuleType, time_scale: float) -> None:
    demo.say(f"helpdesk MCP server at {app.helpdesk.server}; read tools: {sorted(app.READS)}")

    demo.say("\n1. Order o-1 is 2 days late: a ticket opens and the customer hears once")
    DESK.lose_response.add("create_ticket")  # The helpdesk opens the ticket, then its answer is lost.
    demo.sql("INSERT INTO logistics.shipments VALUES ('o-1', 'cust-1', 2, false)")
    await demo.until(
        lambda: DESK.messages and mcp_calls("create_ticket") == 2, "the message, and the ticket after its retry"
    )
    ticket = DESK.ticket_for("o-1")
    assert ticket is not None and ticket.priority == "normal" and len(DESK.tickets) == 1
    keys = {a["idempotency_key"] for t, a in DESK.calls if t == "create_ticket"}
    assert len(keys) == 1, keys
    assert mcp_calls("get_customer") == 1 and mcp_calls("get_sla") == 1
    demo.say(f"   the model asked for get_customer, get_sla, open_ticket, message_customer ({len(app.PROMPTS)} turns)")
    demo.say(f"   {ticket.ticket_id} opened {ticket.priority}; create_ticket was called twice with one key, one ticket")
    demo.say(f"   message sent: {DESK.messages[0]['subject']!r}")

    demo.say("\n2. It slips to 4 days, past gold's 3-day SLA: the model escalates")
    prompts = len(app.PROMPTS)
    demo.sql("UPDATE logistics.shipments SET days_late = 4 WHERE order_id = 'o-1'")
    await demo.until(lambda: ticket.priority == "urgent" and len(DESK.messages) == 2, "the escalation")
    assert mcp_calls("get_customer") == 1 and mcp_calls("get_sla") == 1, "MCP reads replayed from the record"
    assert mcp_calls("create_ticket") == 2 and mcp_calls("update_ticket") == 1 and len(DESK.tickets) == 1
    demo.say(f"   the model was asked again ({len(app.PROMPTS) - prompts} turns), the helpdesk was not asked to read")
    demo.say(f"   {ticket.ticket_id} changed in place: {ticket.history}")
    demo.say(f"   a second message: {DESK.messages[1]['subject']!r}; the first stays sent")

    demo.say("\n3. The order is delivered: the ticket closes through the MCP undo")
    demo.sql("UPDATE logistics.shipments SET delivered = true WHERE order_id = 'o-1'")
    await demo.until(lambda: ticket.status == "closed", "the ticket to close")
    assert mcp_calls("close_ticket") == 1 and len(DESK.messages) == 2
    demo.say(f"   {ticket.ticket_id}: {ticket.history}; messages sent: {len(DESK.messages)}")

    demo.say("\n4. A restart, then a change: nothing reaches the helpdesk twice")
    demo.sql("INSERT INTO logistics.shipments VALUES ('o-2', 'cust-2', 1, false)")
    await demo.until(lambda: len(DESK.messages) == 3 and DESK.ticket_for("o-2"), "o-2's ticket and message")
    before = list(DESK.calls)
    prompts = len(app.PROMPTS)
    await app.helpdesk.aclose()  # The endpoint's MCP client goes with it, as in a new process.
    await demo.restart()
    demo.say(f"   restarted the runtime and the endpoint's MCP client; helpdesk calls so far: {len(before)}")
    demo.sql("UPDATE logistics.shipments SET days_late = 2 WHERE order_id = 'o-2'")

    def decided() -> str | None:
        out = demo.client.outcome("late_order_support", "o-2")
        return out if out and "2 days late" in out else None

    out = await demo.until(decided, "o-2 to be decided again")
    await asyncio.sleep(2 / time_scale)  # Two settle windows: anything newly declared would be sent by now.
    assert DESK.calls == before, DESK.calls[len(before) :]
    demo.say(f"   decided again: {out!r}")
    demo.say(f"   the model was asked {len(app.PROMPTS) - prompts} times; the helpdesk was called 0 times")

    reads = sum(mcp_calls(t) for t in app.READS)
    demo.say(f"\nhelpdesk calls: {len(DESK.calls)} ({reads} reads); tickets: {len(DESK.tickets)}")
    demo.say(f"messages sent: {len(DESK.messages)}")


if __name__ == "__main__":
    main(run)
