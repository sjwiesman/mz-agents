"""Three proactive programs contact the same customers under one contact policy.

The policy is a SQL view over the preference center and the complaint queue.
Each workflow reads it before calling a model or declaring an action. When a
customer opts out, every decision that depended on that row reruns and stops
declaring its holds, so the engine cancels the pending outreach together. An
accepted offer is a commitment and stays in place.
"""

from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


class Policy(BaseModel):
    marketing: bool
    service: bool


class Account(BaseModel):
    customer: str
    plan: str
    notes: str


class Brief(BaseModel):
    angle: Literal["adoption", "pricing", "executive_sponsor"]
    note: str = Field(min_length=1, max_length=400)


class Cancellation(BaseModel):
    customer: str
    reason: str


class Category(BaseModel):
    category: Literal["price", "low_usage", "missing_feature", "switching", "other"]


class Acceptance(BaseModel):
    kind: str


class Ticket(BaseModel):
    ticket: str
    customer: str


class Outreach(BaseModel):
    customer: str
    angle: str
    note: str


class Offer(BaseModel):
    customer: str
    kind: Literal["discount", "pause"]
    percent: int
    months: int


class Survey(BaseModel):
    ticket: str
    customer: str


class Status(BaseModel):
    customer: str
    state: Literal["queued", "offered", "accepted", "scheduled", "no_offer", "suppressed"]
    detail: str | None = None


# Retention terms are a business decision. The model only classifies the stated reason.
MENU = {
    "price": {"kind": "discount", "percent": 20, "months": 3},
    "low_usage": {"kind": "pause", "percent": 100, "months": 2},
}

app = App("consent-1")
policies = app.view("app.contact_policy", "customer", Policy)
renewals = app.view("app.renewals", "customer", Account)
cancellations = app.view("app.cancellations", "customer", Cancellation)
acceptances = app.view("app.acceptances", "customer", Acceptance)
closed = app.view("app.closed_tickets", "ticket", Ticket)
budget = Budget("contact_agents", limit=6, window_ms=600_000)


@app.observable(calls=budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def renewal_model(request: Request) -> Reply:
    return await provider.complete(request)


@app.observable(calls=budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def retention_model(request: Request) -> Reply:
    return await provider.complete(request)


writer = Agent(
    "renewal",
    renewal_model,
    Account,
    Brief,
    "Prepare an account manager for a renewal call with an under-used subscription. Choose the angle the "
    "support notes best support and write a short factual note. Do not promise discounts or terms.",
    limits=Limits(turns=1, calls=0),
)

classifier = Agent(
    "retention",
    retention_model,
    Cancellation,
    Category,
    "Classify the main reason a customer gives for cancelling. Use other when the reason is unclear or mixed.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[writer])
async def draft(ctx: Ctx, account: Account) -> Brief:
    prompt = account.model_dump_json(include={"plan", "notes"})
    return (await run_agent(ctx, writer, prompt, bindings=account)).output


@app.compute(loops=[classifier])
async def classify(ctx: Ctx, request: Cancellation) -> Category:
    prompt = request.model_dump_json(include={"reason"})
    return (await run_agent(ctx, classifier, prompt, bindings=request)).output


@app.action(key=lambda item: item.customer)
async def outreach(item: Outreach) -> Outreach:
    print("Queue renewal call", item.customer, item.angle)
    return item


@outreach.update
async def revise_outreach(previous: Outreach, item: Outreach) -> Outreach:
    print("Revise renewal call", item.customer, item.angle)
    return item


@outreach.undo
async def cancel_outreach(item: Outreach) -> None:
    print("Cancel renewal call", item.customer)


@app.action(key=lambda item: item.customer)
async def offer(item: Offer) -> Offer:
    print("Hold retention offer", item.customer, item.kind)
    return item


@offer.undo
async def withdraw_offer(item: Offer) -> None:
    print("Withdraw retention offer", item.customer)


@app.action(key=lambda item: item.ticket)
async def survey(item: Survey) -> Survey:
    print("Schedule satisfaction survey", item.ticket, item.customer)
    return item


@survey.undo
async def cancel_survey(item: Survey) -> None:
    print("Cancel satisfaction survey", item.ticket)


# Every workflow reads the policy before it calls a model. A missing policy row denies contact.


@app.workflow(over=renewals, reads=[policies], calls=[draft], maintain=[outreach])
async def renew(ctx: Ctx, account: Account) -> Status:
    policy = ctx.rows(policies).get(account.customer)
    if policy is None or not policy.marketing:
        return Status(customer=account.customer, state="suppressed")
    brief = await ctx.compute(draft, account)
    await ctx.maintain(outreach, Outreach(customer=account.customer, angle=brief.angle, note=brief.note))
    return Status(customer=account.customer, state="queued", detail=brief.angle)


@app.workflow(over=cancellations, reads=[policies, acceptances], calls=[classify], maintain=[offer], commit=[offer])
async def retain(ctx: Ctx, request: Cancellation) -> Status:
    policy = ctx.rows(policies).get(request.customer)
    if policy is None or not policy.marketing:
        return Status(customer=request.customer, state="suppressed")
    reason = await ctx.compute(classify, request)
    terms = MENU.get(reason.category)
    if terms is None:
        return Status(customer=request.customer, state="no_offer", detail=reason.category)
    target = Offer.model_validate({"customer": request.customer, **terms})
    accepted = ctx.rows(acceptances).get(request.customer)
    if accepted is not None and accepted.kind == target.kind:
        # Committing the exact held target promotes the hold. Later decisions cannot release it.
        await ctx.commit(offer, target)
        return Status(customer=request.customer, state="accepted", detail=target.kind)
    await ctx.maintain(offer, target)
    return Status(customer=request.customer, state="offered", detail=target.kind)


@app.workflow(over=closed, reads=[policies], maintain=[survey])
async def follow_up(ctx: Ctx, ticket: Ticket) -> Status:
    policy = ctx.rows(policies).get(ticket.customer)
    if policy is None or not policy.service:
        return Status(customer=ticket.customer, state="suppressed")
    await ctx.maintain(survey, Survey(ticket=ticket.ticket, customer=ticket.customer))
    return Status(customer=ticket.customer, state="scheduled", detail=ticket.ticket)
