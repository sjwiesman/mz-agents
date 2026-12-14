"""A private billing specialist and a regional finding shared across tickets."""

from pydantic import BaseModel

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


class Check(BaseModel):
    pass


class Review(BaseModel):
    reason: str


class Verdict(BaseModel):
    review: bool


app = App("support-2")
tickets = app.view("app.tickets", "id", Ticket)
access = app.view("app.access", "id", Permission)
balances = app.view("app.balances", "id", Balance)
incidents = app.view("app.incidents", "id", Incident)
model_budget = Budget("support", limit=8, window_ms=600_000)


@app.workflow(over=incidents)
async def regional(ctx: Ctx, row: Incident) -> Finding:
    return Finding(urgent=row.severity >= 3)


@app.observable(calls=model_budget, version=provider.VERSION, retry=provider.RETRY)
async def billing_model(request: Request) -> Reply:
    return await provider.complete(request)


billing = Agent(
    "billing",
    billing_model,
    Ticket,
    Finding,
    "Set urgent to true for overdue, false for current.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(reads=[balances], loops=[billing], observes=[billing_model])
async def ask_billing(ctx: Ctx, ticket: Ticket) -> Finding:
    balance = ctx.rows(balances)[ticket.account]
    prompt = "overdue" if balance.overdue else "current"
    return (await run_agent(ctx, billing, prompt, bindings=ticket)).output


async def check_balance(ctx: Ctx, ticket: Ticket, args: Check) -> Finding:
    return await ctx.compute(ask_billing, ticket)


async def check_region(ctx: Ctx, ticket: Ticket, args: Check) -> Finding:
    return ctx.rows(regional)[ticket.region]


@app.observable(calls=model_budget, version=provider.VERSION, retry=provider.RETRY)
async def supervisor_model(request: Request) -> Reply:
    return await provider.complete(request)


supervisor = Agent(
    "supervisor",
    supervisor_model,
    Ticket,
    Verdict,
    "First call balance, then region, exactly once each. If both results have urgent=false, finish with review=false. "
    "If either has urgent=true, call review once with reason exactly 'urgent', then finish with review=true.",
    tools=(
        Tool("balance", Check, check_balance, "Check billing urgency."),
        Tool("region", Check, check_region, "Check service urgency."),
        Tool("review", Review, description="Stage one review with reason 'urgent'."),
    ),
    limits=Limits(turns=4, calls=3, proposals=1),
)


@app.action(key=str)
async def hold(op: ActionCtx, target: str) -> str:
    return op.id


@hold.undo
async def release(receipt: str) -> None:
    print("Released review", receipt)


@app.workflow(
    over=tickets,
    reads=[access, regional],
    calls=[ask_billing],
    observes=[supervisor_model],
    maintain=[hold],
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
