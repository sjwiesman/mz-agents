"""A private billing specialist and a regional finding shared across tickets."""

from pydantic import BaseModel

from mz_workflows import App, Budget, Ctx, Operation
from mz_workflows.agents import Agent, Call, Final, Reply, Request, Tool, run_agent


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


class Check(BaseModel):
    pass


class Review(BaseModel):
    reason: str


class Verdict(BaseModel):
    review: bool


app = App("support-1")
tickets = app.view("app.tickets", "id", Ticket)
access = app.view("app.access", "id", Permission)
balances = app.view("app.balances", "id", Balance)
incidents = app.view("app.incidents", "id", Incident)
calls = Budget("support", limit=100, window_ms=60000)


@app.workflow(over=incidents)
async def regional(ctx: Ctx, row: Incident) -> Finding:
    return Finding(urgent=row.severity >= 3)


@app.observable(calls=calls)
async def billing_model(request: Request) -> Reply:
    return Reply(answer=Final(output={"urgent": request.prompt == "overdue"}))


billing = Agent("billing", billing_model, Ticket, Finding, "Flag overdue accounts.")


@app.compute(reads=[balances], loops=[billing], observes=[billing_model])
async def ask_billing(ctx: Ctx, ticket: Ticket) -> Finding:
    balance = ctx.rows(balances)[ticket.account]
    prompt = "overdue" if balance.overdue else "current"
    return (await run_agent(ctx, billing, prompt, bindings=ticket)).output


async def check_balance(ctx: Ctx, ticket: Ticket, args: Check) -> Finding:
    return await ctx.compute(ask_billing, ticket)


async def check_region(ctx: Ctx, ticket: Ticket, args: Check) -> Finding:
    return ctx.rows(regional)[ticket.region]


@app.observable(calls=calls)
async def supervisor_model(request: Request) -> Reply:
    if request.turn <= 2:
        return Reply(answer=Call(tool=("balance", "region")[request.turn - 1], arguments={}))
    urgent = any(item.result == {"urgent": True} for item in request.history)
    if request.turn == 3 and urgent:
        return Reply(answer=Call(tool="review", arguments={"reason": "urgent"}))
    return Reply(answer=Final(output={"review": urgent}))


supervisor = Agent(
    "supervisor",
    supervisor_model,
    Ticket,
    Verdict,
    "Check billing and regional service. Propose review for either urgent finding.",
    tools=(Tool("balance", Check, check_balance), Tool("region", Check, check_region), Tool("review", Review)),
)


@app.action("maintain", key=str)
async def hold(op: Operation[str, str]) -> str:
    return op.id


@app.workflow(
    over=tickets,
    reads=[access, regional],
    calls=[ask_billing],
    observes=[supervisor_model],
    actions=[hold],
    loops=[supervisor],
)
async def support(ctx: Ctx, ticket: Ticket) -> str:
    permission = ctx.rows(access).get(ticket.account)
    if not permission or not permission.allowed:
        return "restricted"
    decision = await run_agent(ctx, supervisor, "Triage this ticket.", bindings=ticket)
    if decision.output.review:
        if len(decision.proposals) != 1:
            raise ValueError("expected a single review proposal")
        proposal = decision.proposals[0]
        if proposal.tool != "review" or proposal.arguments != Review(reason="urgent"):
            raise ValueError("unsupported review")
        ctx.maintain(hold, ticket.ticket)
        return "held"
    if decision.proposals:
        raise ValueError("unexpected proposal")
    return "clear"
