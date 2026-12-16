"""Contain exposed shipments independently of the investigation and its model calls."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Shipment(BaseModel):
    shipment: str


class Case(BaseModel):
    case_id: str
    lot: str
    report: str


class TestResult(BaseModel):
    signed: bool
    findings: str


class Defect(BaseModel):
    component: str
    symptom: str


class NoArgs(BaseModel):
    pass


class Route(BaseModel):
    team: Literal["inspection", "supplier_quality", "process_engineering"]
    rationale: str = Field(min_length=1)


class Job(BaseModel):
    case_id: str
    team: str


app = App("quality-1")
exposed = app.view("app.exposed", "shipment", Shipment)
cases = app.view("app.open_cases", "case_id", Case)
tests = app.view("app.latest_tests", "lot", TestResult)
calls = app.resource("quality", limit=10, window=timedelta(minutes=10))


@app.action(key=str)
async def block(shipment: str) -> str:
    print("Block dispatch", shipment)
    return shipment


@block.undo
async def release(shipment: str) -> None:
    print("Clear dispatch block", shipment)


@app.workflow(over=exposed, maintain=[block])
async def contain(ctx: Ctx, row: Shipment) -> str:
    return await ctx.maintain(block, row.shipment)


@app.workflow(over=tests)
async def lab(ctx: Ctx, result: TestResult) -> str | None:
    # Unapproved edits all publish the same value.
    return result.findings if result.signed else None


@app.observable(admission=lambda request: calls.consume(), version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def intake_model(request: Request) -> Reply:
    return await provider.complete(request)


intake = Agent(
    "intake",
    intake_model,
    Case,
    Defect,
    "Normalize packaging nonconformance reports into the affected component and observed failure. "
    "Exclude unverified causes and operator speculation.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[intake])
async def diagnose(ctx: Ctx, case: Case) -> Defect:
    return (await run_agent(ctx, intake, case.model_dump_json(include={"report"}), bindings=case)).output


async def lab_evidence(ctx: Ctx, case: Case, args: NoArgs):
    return {"signed_findings": ctx.rows(lab).get(case.lot)}


@app.observable(admission=lambda request: calls.consume(), version=provider.VERSION, timeout_ms=provider.TIMEOUT_MS)
async def routing_model(request: Request) -> Reply:
    if request.history:
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


dispatcher = Agent(
    "dispatcher",
    routing_model,
    Case,
    Route,
    "Assign corrective work from the defect record and signed lab evidence. Inspection owns unresolved causes. "
    "Supplier quality owns confirmed incoming material defects. Process engineering owns plant equipment faults.",
    (Tool("lab_evidence", NoArgs, lab_evidence, "Signed root cause findings for the affected lot."),),
    limits=Limits(turns=2, calls=1),
)


@app.action(key=lambda job: job.case_id)
async def assign(job: Job) -> Job:
    print("Assign corrective work", job)
    return job


@assign.update
async def transfer(previous: Job, job: Job) -> Job:
    print("Transfer", job.case_id, "from", previous.team, "to", job.team)
    return job


@assign.undo
async def close(job: Job) -> None:
    print("Close corrective work", job.case_id)


@app.workflow(over=cases, reads=[lab], calls=[diagnose], loops=[dispatcher], maintain=[assign])
async def investigate(ctx: Ctx, case: Case) -> Route:
    defect = await ctx.compute(diagnose, case)
    route = (await run_agent(ctx, dispatcher, defect.model_dump_json(), bindings=case)).output
    if route.team != "inspection" and not ctx.rows(lab).get(case.lot):
        raise ValueError("specialist assignment requires signed evidence")
    await ctx.maintain(assign, Job(case_id=case.case_id, team=route.team))
    return route
