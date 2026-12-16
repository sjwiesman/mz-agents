"""A regional dispatch desk buys backup courier runs after a missed departure."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from mz_workflows import App, Ctx, Current, DecisionCtx, Result, Until
from mz_workflows.agents import Agent, Final, Limits, Reply, Request, run_agent

# These messages and loads are synthetic. Each message covers an entire depot.
NOTICES = {
    "Aurora": "Aurora transfer desk. All outbound vans available, including cold chain. Taking dry and chilled totes.",
    "Elgin": "Elgin can take dry goods. Refrigeration plant down for the rest of the shift. No cold freight.",
    "Joliet": "Joliet drivers have space on both ambient and refrigerated runs. Accepting both types of freight.",
}
EXPECTED = {"Aurora": "all", "Elgin": "dry_only", "Joliet": "all"}


class Notice(BaseModel):
    depot: str
    message: str


class Coverage(BaseModel):
    accepts: Literal["all", "dry_only", "none", "uncertain"]


class Load(BaseModel):
    id: str
    depot: str
    chilled: bool


class Gate(BaseModel):
    closed: bool


class Terms(Load):
    fee: int


class RequestTrip(BaseModel):
    load: str
    terms: Terms


class Vote(BaseModel):
    outcome: str


class Receipt(BaseModel):
    status: str
    terms: Terms


def build(cohorts: int, seconds: int, live: bool):
    app = App("dispatch-desk")
    notes = app.view("app.notices", "depot", Notice)
    loads = app.view("app.loads", "id", Load)
    gates = app.view("app.gates", "depot", Gate)
    requests = app.view("app.requests", "id", RequestTrip)
    votes = app.view("app.votes", "admission_id", Vote)

    # A burst of three messages must share two calls. The timer wakes
    # the third request even when no new shipment arrives.
    calls = app.resource("triage", limit=2, window=timedelta(seconds=4))
    spend = app.resource("couriers", limit=300 * cohorts, window=timedelta(seconds=seconds))
    once = app.resource("load", limit=1)

    @app.observable(
        version=provider.VERSION if live else "fixture",
        admission=lambda r: calls.consume(),
        timeout_ms=provider.TIMEOUT_MS,
    )
    async def model(request: Request) -> Reply:
        if live:
            return await provider.complete(request)
        notice = Notice.model_validate_json(request.prompt)
        return Reply(answer=Final(output={"accepts": EXPECTED[notice.depot]}), units=0)

    duty = Agent(
        "duty",
        model,
        Notice,
        Coverage,
        "You manage courier intake. Classify the depot's current service. All means both dry and chilled freight. "
        "Choose uncertain if the message does not establish the scope of service.",
        limits=Limits(turns=1, calls=0),
    )

    @app.workflow(over=notes, loops=[duty])
    async def coverage(ctx: Ctx, note: Notice) -> Coverage:
        answer = await run_agent(ctx, duty, note.model_dump_json(), bindings=note)
        return answer.output

    @app.workflow(over=loads, reads=[gates, coverage])
    async def eligible(ctx: Ctx, load: Load) -> Terms | None:
        gate = ctx.rows(gates).get(load.depot)
        if gate is None or gate.closed:
            return None
        service = ctx.rows(coverage)[load.depot].accepts
        if service == "all" or (service == "dry_only" and not load.chilled):
            return Terms(**load.model_dump(), fee=100)
        return None

    def cost(req: RequestTrip):
        # Distinct attempts compete for one permanent dispatch right.
        # Only the money ages out of the rolling window.
        yield once.consume(key=req.load)
        yield spend.consume(req.terms.fee, key=req.terms.depot)

    @app.decision(over=requests, reads=[votes], admission=cost, requires=Current(eligible, key="load", value="terms"))
    def book(ctx: DecisionCtx, req: RequestTrip) -> Receipt:
        def result(status):
            return Receipt(status=status, terms=req.terms)

        return ctx.finalize(
            result("booked"),
            otherwise=result("over_limit"),
            pending=Until(
                votes, accept="approved", release={"rejected": result("rejected"), "superseded": result("superseded")}
            ),
        )

    @app.action(key=lambda terms: terms.id)
    async def courier(terms: Terms) -> str:
        # Simulated confirmation. No carrier API is contacted.
        return "van-" + terms.id

    @app.workflow(over=book.results, commit=[courier])
    async def dispatch(ctx: Ctx, result: Result[Receipt]) -> str:
        if result.value.status != "booked":
            return result.value.status
        return await ctx.commit(courier, result.value.terms)

    return app
