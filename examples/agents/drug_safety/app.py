"""File adverse event reports by a deadline and correct them as evidence changes.

A filing cannot be undone. The history of data locks is append-only, so the workflow folds over it
and commits one numbered submission whenever the conclusion differs from the one on file.
"""

from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from examples.agents.ambient import Undecided, agent, keep_standing
from mz_workflows import ActionCtx, App, Budget, Continue, Ctx, Stop
from mz_workflows.agents import Reply, Request

type Event = Literal["liver_failure", "anaphylaxis", "cardiac_arrest", "other"]


class Narrative(BaseModel):
    narrative: str


class Assessment(BaseModel):
    serious: bool
    unexpected: bool
    related: bool
    event: Event


class Conclusion(BaseModel):
    """What should be on file. An absent event means nothing reportable."""

    event: str | None
    basis: str


class CaseRow(BaseModel):
    case_id: str


class Ledger(BaseModel):
    """What the regulator holds after the locks seen so far."""

    submissions: int = 0
    on_file: str | None = None
    original: str | None = None


class Submission(BaseModel):
    case_id: str
    number: int
    kind: Literal["initial", "amendment", "nullification"]
    event: str | None
    basis: str
    amends: str | None


app = App("drug-safety-1")
unassessed = app.view("app.lock_narratives", "lock", Narrative)
concluded = app.view("app.conclusions", "lock", Conclusion)
cases = app.view("app.cases", "case_id", CaseRow)


@app.observable(version=provider.VERSION, calls=Budget("safety", 20, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


assessor = agent(
    app,
    "assessor",
    shows=Narrative,
    gives=Assessment,
    model=model,
    instructions="Assess an adverse event narrative. Mark it related unless the narrative establishes "
    "another cause. Expected events are headache and nausea.",
)


@app.action(key=lambda s: f"{s.case_id}/{s.number}")
async def submit(op: ActionCtx, submission: Submission) -> str:
    print("Submit", op.key, submission.kind, submission.event, "on", submission.basis)
    return f"REG-{op.key}"


@app.workflow(over=unassessed, calls=[assessor])
async def assess(ctx: Ctx, lock: Narrative) -> Assessment:
    result = await ctx.compute(assessor, lock)
    if isinstance(result, Undecided):
        # Publish nothing. The deadline supplies a conservative conclusion in SQL.
        await keep_standing(ctx)
    return result


@app.workflow(over=concluded, final=True)
async def conclude(ctx: Ctx, conclusion: Conclusion) -> Conclusion:
    # The model's answer and the deadline race. The first one to arrive binds this lock for good.
    return ctx.finalize(conclusion)


async def correct(ctx: Ctx, case_id: str, ledger: Ledger, conclusion: Conclusion) -> Ledger:
    """Submit whatever brings the regulator's record in line with the conclusion."""
    if conclusion.event == ledger.on_file:
        return ledger
    number = ledger.submissions + 1
    kind = "initial" if number == 1 else "amendment" if conclusion.event else "nullification"
    receipt = await ctx.commit(
        submit,
        Submission(
            case_id=case_id,
            number=number,
            kind=kind,
            event=conclusion.event,
            basis=conclusion.basis,
            amends=ledger.original,
        ),
    )
    return Ledger(submissions=number, on_file=conclusion.event, original=ledger.original or receipt)


async def advance(ctx: Ctx, i: int, ledger: Ledger, case_id: str) -> Continue[Ledger] | Stop[Ledger]:
    lock = f"{case_id}/{i + 1}"
    first = ctx.rows(conclude).get(lock)
    if first is None:
        return Stop(ledger)
    ledger = await correct(ctx, case_id, ledger, first)
    if first.basis == "deadline":
        # The assessment may still arrive. Its place in the sequence comes before the next lock,
        # so submission numbers stay fixed whichever way that turns out.
        late = ctx.rows(conclude).get(f"{lock}/late")
        if late is None:
            return Stop(ledger)
        if late.basis != "superseded":
            ledger = await correct(ctx, case_id, ledger, late)
    return Continue(ledger)


@app.workflow(over=cases, reads=[conclude], loops=[advance], commit=[submit])
async def file(ctx: Ctx, case: CaseRow) -> Ledger:
    return await ctx.loop("locks", init=Ledger(), inputs=case.case_id, transition=advance)
