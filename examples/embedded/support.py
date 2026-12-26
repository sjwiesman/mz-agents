"""An agent that answers tickets. It can look up an order, refund it and propose a discount.

A script stands in for the model, so the example needs no API key. To use a provider, pass its adapter
to app.model in place of Script, such as Claude from mz_workflows.agents.anthropic.

    mz-workflows-sdk build examples.embedded.support:app --out support.pb
    mz-workflows-sdk serve examples.embedded.support:app
"""

from typing import Any

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, ReadCtx
from mz_workflows.agents import Adapter, Call, Limits, Reply, Request, ToolError


class Ticket(BaseModel):
    id: str
    order: str
    text: str


class Order(BaseModel):
    id: str
    cents: int


class Refund(BaseModel):
    order: str
    cents: int


class Discount(BaseModel):
    order: str
    percent: int


class Answer(BaseModel, extra="forbid"):
    message: str


def script(request: Request) -> Reply:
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


class Script(Adapter):
    """Answers every request with `script`. A change to the script needs a new version."""

    @property
    def version(self) -> str:
        return "scripted-1"

    async def turn(self, request: Request) -> Reply:
        return script(request)


app = App("support-1")
tickets = app.view("app.tickets", "id", Ticket)
orders = app.view("app.orders", "id", Order)
model = app.model("model", Script())


@app.action(key="order")
async def refund(ctx: ActionCtx, target: Refund) -> str:
    print(f"refunded {target.order}", flush=True)
    return f"refund-{ctx.key}"


# The agent only proposes this one, so it runs only if a workflow commits a proposal.
@app.action(key="order")
async def discount(ctx: ActionCtx, target: Discount) -> str:
    return f"discount-{ctx.key}"


def find(ctx: ReadCtx, ticket: Ticket) -> Order:
    order = ctx.read(orders, ticket.order)
    if order is None:
        raise ToolError(f"There is no order {ticket.order}.")
    return order


@app.tool(uses=[orders])
async def look(ctx: ReadCtx, case: Ticket) -> Order:
    """Look up the order of the ticket."""
    return find(ctx, case)


@app.tool(uses=[orders], commit=[refund])
async def pay_back(ctx: Ctx, case: Ticket) -> str:
    """Refund the whole order."""
    order = find(ctx, case)
    return await ctx.commit(refund, Refund(order=order.id, cents=order.cents))


@app.tool(proposes=discount)
def suggest(case: Ticket, percent: int) -> Discount:
    """Suggest a discount on the next order."""
    return Discount(order=case.order, percent=percent)


support = app.agent(
    "support",
    over=tickets,
    prompt=lambda ticket: ticket.text,
    model=model,
    output=Answer,
    instructions="Help the customer. Refund an order that did not arrive.",
    tools=[look, pay_back, suggest],
    commit=[refund],
    limits=Limits(turns=6),
)
