"""A private billing specialist and a regional finding shared across tickets."""

from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import ActionCtx, App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Ticket(BaseModel):
    ticket: str
    account: str
    region: str


class Permission(BaseModel):
    allowed: bool


class Balance(BaseModel):
    overdue: bool


class Incident(BaseModel):
    severity: int


class Finding(BaseModel):
    urgent: bool


class NoArgs(BaseModel):
    pass


class Recommendation(BaseModel):
    needs_review: bool
    summary: str = Field(min_length=1)


class Triage(BaseModel):
    status: Literal["restricted", "held", "clear"]
    summary: str | None = None


app = App("support-3")
tickets = app.view("app.tickets", "id", Ticket)
access = app.view("app.access", "id", Permission)
balances = app.view("app.balances", "id", Balance)
incidents = app.view("app.incidents", "id", Incident)
model_budget = Budget("support", limit=8, window_ms=600_000)


@app.workflow(over=incidents)
async def regional(ctx: Ctx, row: Incident) -> Finding:
    return Finding(urgent=row.severity >= 3)


@app.observable(calls=model_budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def billing_model(request: Request) -> Reply:
    return await provider.complete(request)


billing = Agent(
    "billing",
    billing_model,
    Ticket,
    Finding,
    "You're on the billing team. Overdue payments need urgent attention.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(reads=[balances], loops=[billing])
async def ask_billing(ctx: Ctx, ticket: Ticket) -> Finding:
    balance = ctx.rows(balances)[ticket.account]
    status = "has an overdue payment" if balance.overdue else "is up to date on payments"
    prompt = f"The customer {status}. Is there an urgent billing issue?"
    return (await run_agent(ctx, billing, prompt, bindings=ticket)).output


async def check_balance(ctx: Ctx, ticket: Ticket, args: NoArgs) -> Finding:
    return await ctx.compute(ask_billing, ticket)


async def check_region(ctx: Ctx, ticket: Ticket, args: NoArgs) -> Finding:
    return ctx.rows(regional)[ticket.region]


@app.observable(calls=model_budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def supervisor_model(request: Request) -> Reply:
    # Repeating a lookup within the same snapshot gives the same finding.
    used = {item.call.tool for item in request.history}
    available = {name: tool for name, tool in request.tools.items() if name not in used}
    return await provider.complete(request.model_copy(update={"tools": available}))


supervisor = Agent(
    "supervisor",
    supervisor_model,
    Ticket,
    Recommendation,
    "You're a support lead. An urgent billing issue or regional service incident warrants human review. "
    "Otherwise the ticket can stay in the normal queue.",
    tools=(
        Tool("balance", NoArgs, check_balance, "Ask the billing team about the customer's payment status."),
        Tool("region", NoArgs, check_region, "Find active service issues in the customer's region."),
    ),
    limits=Limits(turns=3, calls=2, proposals=0),
)


@app.action(key=str)
async def hold(op: ActionCtx, target: str) -> str:
    return op.id


@hold.undo
async def release(receipt: str) -> None:
    print("Released review", receipt)


@app.workflow(
    over=tickets,
    reads=[access, regional, balances],
    calls=[ask_billing],
    maintain=[hold],
    loops=[supervisor],
)
async def support(ctx: Ctx, ticket: Ticket) -> Triage:
    permission = ctx.rows(access).get(ticket.account)
    if not permission or not permission.allowed:
        return Triage(status="restricted")

    prompt = (
        "Could you check this customer's billing and local service issues? "
        "Does this ticket need human review? Let me know why."
    )
    decision = await run_agent(ctx, supervisor, prompt, bindings=ticket)

    # Only a recommendation corroborated by the current records can change the hold.
    urgent = ctx.rows(balances)[ticket.account].overdue or ctx.rows(regional)[ticket.region].urgent
    if decision.output.needs_review != urgent:
        raise ValueError("recommendation disagrees with the ticket records")
    if urgent:
        ctx.maintain(hold, ticket.ticket)
    return Triage(status="held" if urgent else "clear", summary=decision.output.summary)
