"""Watch used books as they arrive and alert a collector once per matching copy."""

from datetime import datetime

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import ActionCtx, App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


class Candidate(BaseModel):
    watch: str
    copy_id: str
    preference: str
    condition: str


class Delivery(BaseModel):
    enabled: bool
    notify_after: datetime


class Finding(BaseModel):
    matches: bool
    reason: str = Field(min_length=1)


class Pair(BaseModel):
    watch: str
    copy_id: str


app = App("bookshop-1")
candidates = app.view("app.candidates", "pair_id", Candidate)
delivery = app.view("app.delivery", "watch", Delivery)


@app.observable(version=provider.VERSION, calls=Budget("collector", 4, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


bookseller = Agent(
    "bookseller",
    model,
    Candidate,
    Finding,
    "Match used books to collectors' standing requests. Treat condition notes as evidence. "
    "A required feature must be confirmed in the notes. Explain the deciding detail briefly.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[bookseller])
async def inspect_copy(ctx: Ctx, candidate: Candidate) -> Finding:
    details = candidate.model_dump_json(include={"preference", "condition"})
    return (await run_agent(ctx, bookseller, details, bindings=candidate)).output


@app.action(key=lambda pair: f"{pair.watch}/{pair.copy_id}")
async def shortlist(pair: Pair) -> Pair:
    print("Add to the bookseller's shortlist", pair.copy_id)
    return pair


@shortlist.undo
async def remove(pair: Pair) -> None:
    print("Remove from shortlist", pair.copy_id)


@app.action(key=lambda pair: f"{pair.watch}/{pair.copy_id}")
async def notify(op: ActionCtx, pair: Pair) -> str:
    # The notification service resolves the subscriber and current listing from these IDs.
    print("Send a listing alert for", pair.copy_id, "to", pair.watch)
    return op.id


@app.workflow(over=candidates, reads=[delivery], calls=[inspect_copy], maintain=[shortlist], commit=[notify])
async def discover(ctx: Ctx, candidate: Candidate) -> Finding | None:
    contact = ctx.rows(delivery).get(candidate.watch)
    if not contact or not contact.enabled:
        return None

    # Freeze the assessment of this exact request and condition note. Availability,
    # price eligibility, permission and the end of quiet hours remain live.
    finding = await ctx.step(inspect_copy, candidate)
    if finding.matches:
        pair = Pair(watch=candidate.watch, copy_id=candidate.copy_id)
        await ctx.maintain(shortlist, pair)
        await ctx.sleep_until(contact.notify_after)
        await ctx.commit(notify, pair)
    return finding
