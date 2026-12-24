"""One sensible way through case D1. The script tests the plumbing. It cannot read another message."""

from examples.agents.provider import tried
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import answer, call, calls


def reply(request: Request) -> Reply:
    past = {tool: content for tool, _, _, content in tried(request)}
    if "read_orders" not in past:
        return calls(("read_orders", {}), ("read_engineering_notes", {}), ("read_broker_offer", {}))
    if "assign_order" not in past:
        # This one stands whatever the supplier says.
        return call("assign_order", order="O4", source="broker")
    if "email_supplier" not in past:
        question = (
            "What is the most of rev B you can ship on Friday? Is the coating of rev C free of hexavalent chromium?"
        )
        return call("email_supplier", reply_to="M0", text=question)
    if "answer" not in past["email_supplier"]:
        return answer(status="waiting for the supplier", unfilled=[])
    if "best_combination" not in past:
        available = {"original": 550, "alternative": 600, "broker": 100}
        acceptable = {
            "O1": ["original", "broker"],
            "O2": ["original", "alternative", "broker"],
            "O3": ["original"],
            "O4": ["original", "broker"],
        }
        return call("best_combination", available=available, acceptable=acceptable)
    if "buy_from_supplier" not in past:
        return calls(
            ("buy_from_supplier", {"source": "original", "units": 550}),
            ("buy_from_supplier", {"source": "alternative", "units": 500}),
        )
    if past["assign_order"].startswith("O4"):
        sources = {"O1": "original", "O2": "alternative", "O3": "original"}
        return calls(*(("assign_order", {"order": order, "source": source}) for order, source in sources.items()))
    return answer(status="done", unfilled=[])
