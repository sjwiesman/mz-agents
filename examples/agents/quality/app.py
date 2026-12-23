"""Contain exposed shipments independently of the investigation and its model calls."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.quality.script import reply
from mz_workflows import App, Ctx, ReadCtx
from mz_workflows.agents import Turn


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
requests = app.pool("requests", limit=10, window=timedelta(minutes=10))


def one_request(turn: Turn):
    yield requests.take("quality", 1)


model = app.model("model", provider.adapter(reply), rules=one_request)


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


intake = app.agent(
    "intake",
    case=Case,
    model=model,
    output=Defect,
    instructions="Normalize packaging nonconformance reports into the affected component and observed failure. "
    "Exclude unverified causes and operator speculation.",
)


@app.tool(uses=[lab])
def lab_evidence(ctx: ReadCtx, case: Case) -> str | None:
    """Look up the signed root cause findings for the affected lot. Null means there are none yet."""
    return ctx.read(lab, case.lot)


dispatcher = app.agent(
    "dispatcher",
    case=Case,
    model=model,
    output=Route,
    instructions="Assign corrective work from the defect record and signed lab evidence. Inspection owns unresolved "
    "causes. Supplier quality owns confirmed incoming material defects. Process engineering owns plant equipment "
    "faults.",
    tools=[lab_evidence],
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


@app.workflow(over=cases, uses=[lab, intake, dispatcher], maintain=[assign])
async def investigate(ctx: Ctx, case: Case) -> Route:
    defect = (await ctx.call(intake, case, case.report)).output
    route = (await ctx.call(dispatcher, case, defect.model_dump_json())).output
    if route.team != "inspection" and not ctx.read(lab, case.lot):
        # The model can be wrong about this, so the workflow decides.
        route = Route(team="inspection", rationale="A specialist needs signed evidence.")
    await ctx.maintain(assign, Job(case_id=case.case_id, team=route.team))
    return route
