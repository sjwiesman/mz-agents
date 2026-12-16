"""Same shipment terms, produced by either a helper or an agent tool."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_workflows import App, Ctx, Current, DecisionCtx, Result, Review
from mz_workflows.agents import Agent, Call, Final, Reply, Request, Tool, run_agent


class Load(BaseModel):
    id: str
    lane: str


class Tariff(BaseModel):
    cents: int


class Service(BaseModel):
    service: Literal["rail", "air"]


class Terms(Service):
    cost: int


class Submission(BaseModel):
    load: str
    terms: Terms


class Vote(BaseModel):
    approved: bool


class Receipt(BaseModel):
    status: str
    request: Submission


def build(*, timeout=None, guard=True, agent=False, recheck_send=False, checked=False, stubborn=False):
    app = App("authority-lab")
    loads = app.view("app.loads", "id", Load, readiness="app.readiness")
    rates = app.view("app.rates", "lane", Tariff)
    requests = app.view("app.requests", "id", Submission)
    votes = app.view("app.votes", "review_id", Vote)
    credit = app.resource("credit", limit=100)
    calls = []

    def rate(ctx, lane):
        calls.append("rate")
        # The carrier quotes whole dollars. A fractional change can
        # invalidate a read but leave the actual contract identical.
        return ctx.rows(rates)[lane].cents // 100

    if agent:

        @app.observable(version="scripted")
        async def model(request: Request) -> Reply:
            calls.append(f"model-{request.turn}")
            if not request.history:
                return Reply(answer=Call(tool="quote", arguments={"service": "rail"}))
            amount = 40 if stubborn else request.history[-1].result
            return Reply(answer=Final(output={"service": "rail", "cost": amount}))

        async def quote(ctx: Ctx, load: Load, selected: Service) -> int:
            return rate(ctx, load.lane + "/" + selected.service)

        planner = Agent(
            "planner", model, Load, Terms, "Choose a quoted freight service.", tools=(Tool("quote", Service, quote),)
        )

        @app.workflow(over=loads, reads=[rates], loops=[planner])
        async def plan(ctx: Ctx, load: Load) -> Terms:
            answer = await run_agent(ctx, planner, "Route the shipment.", bindings=load)
            return answer.output
    else:

        @app.compute(reads=[rates])
        async def tariff(ctx: Ctx, lane: str) -> int:
            return rate(ctx, lane + "/rail")

        @app.workflow(over=loads, calls=[tariff])
        async def plan(ctx: Ctx, load: Load) -> Terms:
            amount = await ctx.compute(tariff, load.lane)
            calls.append("plan")
            return Terms(service="rail", cost=amount)

    basis = plan
    if checked:
        # These rules must hold even when the model never looked at
        # the other carrier or repeated a price from an earlier quote.
        @app.workflow(over=loads, reads=[plan, rates])
        async def eligible(ctx: Ctx, load: Load) -> Terms | None:
            proposed = ctx.rows(plan)[load.id]
            prices = {s: ctx.rows(rates)[load.lane + "/" + s].cents // 100 for s in ("rail", "air")}
            calls.append("check")
            if proposed.cost == prices[proposed.service] == min(prices.values()):
                return proposed
            return None

        basis = eligible

    def claim(row: Submission):
        return credit.consume(row.terms.cost)

    @app.decision(
        over=requests,
        reads=[votes],
        admission=claim,
        requires=Current(basis, key="load", value="terms") if guard else None,
    )
    def authorize(ctx: DecisionCtx, row: Submission) -> Receipt:
        def verdict(status):
            return Receipt(request=row, status=status)

        return ctx.finalize(
            verdict("accepted"),
            otherwise=verdict("shortage"),
            review=Review(
                from_view=votes,
                on_rejected=verdict("rejected"),
                **({"on_superseded": verdict("superseded")} if guard else {}),
                **({"expires_after": timedelta(seconds=timeout), "on_expired": verdict("expired")} if timeout else {}),
            ),
        )

    @app.action(key=lambda request: request.load)
    async def ship(request: Submission) -> str:
        calls.append("sent")
        return request.terms.service

    @app.workflow(over=authorize.results, reads=[basis] if recheck_send else [], commit=[ship])
    async def dispatch(ctx: Ctx, result: Result[Receipt]) -> str:
        receipt = result.value
        if receipt.status != "accepted":
            return receipt.status
        request = receipt.request
        if recheck_send and ctx.rows(basis).get(request.load) != request.terms:
            return "needs-reconciliation"
        return await ctx.commit(ship, request)

    def setup(db):
        db.execute("CREATE TABLE app.readiness(ready bool)")
        db.execute("INSERT INTO app.readiness VALUES (true)")
        db.execute("CREATE TABLE app.loads(id text, lane text)")
        db.execute("INSERT INTO app.loads VALUES ('A','West')")
        db.execute("CREATE TABLE app.prices(lane text, revision int, cents int)")
        db.execute("INSERT INTO app.prices VALUES ('West/rail',1,4000),('West/air',1,8000)")
        db.execute("""CREATE VIEW app.rates AS SELECT DISTINCT ON (lane) lane, cents
                      FROM app.prices ORDER BY lane, revision DESC""")
        db.execute("CREATE INDEX ON app.rates(lane)")
        db.execute("CREATE TABLE app.requests(id text, load text, terms jsonb)")
        db.execute("CREATE TABLE app.votes(review_id text,approved bool)")

    return app, setup, calls
