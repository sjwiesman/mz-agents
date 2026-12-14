"""Group incoming support reports on the incident board while the evidence matches."""

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Report(BaseModel):
    ticket: str
    account: str
    region: str
    body: str


class Permission(BaseModel):
    allowed: bool


class Advisory(BaseModel):
    incident: str
    impact: str
    severity: int


class Status(BaseModel):
    incident: str | None
    impact: str | None


class Symptom(BaseModel):
    feature: str
    failure: str


class NoArgs(BaseModel):
    pass


class Assessment(BaseModel):
    incident: str | None = Field(description="Matching active incident ID, or null for independent investigation")
    reason: str = Field(min_length=1)


class Link(BaseModel):
    ticket: str
    incident: str


app = App("incidents-1")
reports = app.view("app.reports", "ticket", Report)
permissions = app.view("app.permissions", "account", Permission)
advisories = app.view("app.advisories", "region", Advisory)
budget = Budget("operations", limit=10, window_ms=600_000)


@app.workflow(over=advisories)
async def regional(ctx: Ctx, advisory: Advisory) -> Status:
    # Only customer-facing incidents appear on the regional board.
    if advisory.severity < 3:
        return Status(incident=None, impact=None)
    return Status(incident=advisory.incident, impact=advisory.impact)


@app.observable(calls=budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def intake_model(request: Request) -> Reply:
    return await provider.complete(request)


intake = Agent(
    "intake",
    intake_model,
    Report,
    Symptom,
    "Extract the broken feature and the failure the customer actually observed. "
    "Omit personal details and speculation about the cause.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[intake])
async def diagnose(ctx: Ctx, report: Report) -> Symptom:
    return (await run_agent(ctx, intake, report.body, bindings=report)).output


async def current_incident(ctx: Ctx, report: Report, args: NoArgs) -> Status:
    return ctx.rows(regional)[report.region]


@app.observable(calls=budget, version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def desk_model(request: Request) -> Reply:
    if request.history:
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


desk = Agent(
    "desk",
    desk_model,
    Report,
    Assessment,
    "Group support reports with active regional incidents when the published impact explains the failure. "
    "Keep unrelated reports separate, even during a major outage.",
    (
        Tool(
            "current_incident",
            NoArgs,
            current_incident,
            "The current incident ID and impact in this customer's region.",
        ),
    ),
    limits=Limits(turns=2, calls=1),
)


@app.action(key=lambda link: link.ticket)
async def attach(link: Link) -> Link:
    print("Link", link.ticket, "to", link.incident)
    return link


@attach.update
async def move(previous: Link, link: Link) -> Link:
    print("Move", link.ticket, "from", previous.incident, "to", link.incident)
    return link


@attach.undo
async def detach(link: Link) -> None:
    print("Unlink", link.ticket, "from", link.incident)


@app.workflow(over=reports, reads=[permissions, regional], calls=[diagnose], loops=[desk], maintain=[attach])
async def correlate(ctx: Ctx, report: Report) -> Assessment | None:
    permission = ctx.rows(permissions).get(report.account)
    if not permission or not permission.allowed:
        return None

    symptom = await ctx.compute(diagnose, report)
    assessment = (await run_agent(ctx, desk, symptom.model_dump_json(), bindings=report)).output
    if assessment.incident is not None:
        # The model cannot select a different region or link to a closed incident.
        active = ctx.rows(regional)[report.region]
        if assessment.incident != active.incident:
            raise ValueError("incident is not active in this region")
        await ctx.maintain(attach, Link(ticket=report.ticket, incident=assessment.incident))
    return assessment
