"""An agent that answers tickets. It can look up an order, refund it and propose a discount.

A script stands in for the model, so the example needs no API key. To use a provider, replace `script`
with a function that sends the request to it, and change the version of MODEL.

    launch.sh support <artifact-path>                       writes the artifact
    launch.sh support <artifact-path> <websocket-address>   serves it
"""

import sys
from pathlib import Path
from typing import Any

from mz_sdk_python import ActionContext, Call, Context, ModelRequest, Reply, ToolError, Worker
from mz_sdk_python.agents import Ask
from mz_sdk_python.declarations import Action, Agent, Application, Limits, Model, Tool, View, build
from pydantic import BaseModel


class Ticket(BaseModel, frozen=True):
    id: str
    order: str
    text: str


class Order(BaseModel, frozen=True):
    id: str
    cents: int


class Refund(BaseModel, frozen=True):
    order: str
    cents: int


class Discount(BaseModel, frozen=True):
    order: str
    percent: int


class Nothing(BaseModel):
    """A tool without arguments."""


class Percent(BaseModel):
    percent: int


class Answer(BaseModel):
    message: str


TICKETS = View("app.tickets", Ticket, "id")
ORDERS = View("app.orders", Order, "id")
REFUND = Action("refund", Refund, str, key="order")
DISCOUNT = Action("discount", Discount, str, key="order")

LOOK = Tool("look", "Look up the order of the ticket.", Nothing, reads=(ORDERS,))
PAY_BACK = Tool("pay_back", "Refund the whole order.", Nothing, reads=(ORDERS,), commits=(REFUND,))
SUGGEST = Tool("suggest", "Suggest a discount on the next order.", Percent, proposes=DISCOUNT)

MODEL = Model("model", "scripted-1")
SUPPORT = Agent(
    "support",
    TICKETS,
    Answer,
    model=MODEL,
    instructions="Help the customer. Refund an order that did not arrive.",
    tools=(LOOK, PAY_BACK, SUGGEST),
    limits=Limits(turns=6),
)

APPLICATION = Application("support-1", (SUPPORT,))


def script(request: ModelRequest) -> Reply:
    """Look, refund and suggest a discount, and then say how the refund went."""

    def use(tool: str, **arguments: Any) -> Reply:
        return Reply(calls=[Call(id=f"call-{len(request.history)}", tool=tool, arguments=arguments)])

    match request.history:
        case []:
            return use("look")
        case [_]:
            return use("pay_back")
        case [_, _]:
            return use("suggest", percent=10)
        case [_, paid, *_]:
            (result,) = paid.results
            return Reply(output={"message": "Please wait for us to check." if result.error else "It is refunded."})
    raise AssertionError("a history has one of these lengths")


def support(ask: Ask = script) -> Worker:
    """Bind the declarations to this code and a model."""
    worker = Worker()

    def find(ctx: Context, ticket: Ticket) -> Order:
        order = ctx.read(ORDERS, ticket.order)
        if order is None:
            raise ToolError(f"There is no order {ticket.order}.")
        return order

    def look(ctx: Context, ticket: Ticket, arguments: Nothing) -> Order:
        return find(ctx, ticket)

    def pay_back(ctx: Context, ticket: Ticket, arguments: Nothing) -> str:
        order = find(ctx, ticket)
        return ctx.commit(REFUND, Refund(order=order.id, cents=order.cents)).await_result()

    def suggest(ctx: Context, ticket: Ticket, arguments: Percent) -> Discount:
        return Discount(order=ticket.order, percent=arguments.percent)

    def refund(request: ActionContext, target: Refund) -> str:
        print(f"refunded {target.order}", flush=True)
        return f"refund-{request.key}"

    worker.model(MODEL, ask)
    worker.agent(
        SUPPORT,
        prompt=lambda ticket: ticket.text,
        tools={LOOK: look, PAY_BACK: pay_back, SUGGEST: suggest},
    )
    worker.action(REFUND, apply=refund)
    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        support().serve(path.read_bytes(), sys.argv[2])
