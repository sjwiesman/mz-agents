"""Allocate a lane's single standby trailer across loads missing the rail cutoff."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.freight.script import reply
from mz_workflows import App, Continue, Ctx, HelperCtx, Stop
from mz_workflows.agents import Turn


class Lane(BaseModel):
    lane: str


class Candidate(BaseModel):
    load_id: str
    net_savings_cents: int
    instructions: str
    service: str


class Terms(BaseModel):
    shipping_instructions: str
    carrier_service: str


class Clearance(BaseModel):
    disposition: Literal["compatible", "conflict", "uncertain"]
    reason: str = Field(min_length=1)


class Reservation(BaseModel):
    lane: str
    load_id: str


class ExceptionDetail(BaseModel):
    load_id: str
    reason: str


class Selection(BaseModel):
    first_exception: ExceptionDetail | None = None
    load_id: str | None = None
    net_savings_cents: int = 0


app = App("freight-1")
lanes = app.view("app.lanes", "lane", Lane)
queue = app.view("app.ranked_loads", "position_key", Candidate)


requests = app.pool("requests", limit=8, window=timedelta(minutes=10))


def one_request(turn: Turn):
    yield requests.take(turn.agent, 1)


model = app.model("model", provider.adapter(reply), rules=one_request)
screen = app.agent(
    "screen",
    case=Terms,
    model=model,
    output=Clearance,
    instructions="Assess handling compatibility for a freight transfer. A mandatory shipper restriction overrides "
    "carrier preferences. Classify missing evidence for a required capability as uncertain.",
)


@app.loop(uses=[queue, screen])
async def select_load(ctx: HelperCtx, i: int, state: Selection, lane: str) -> Continue[Selection] | Stop[Selection]:
    candidate = ctx.read(queue, f"{lane}/{i + 1}")
    if candidate is None:
        return Stop(state)

    # Time, weight and cost affect rank. Only changes to handling terms need a new assessment.
    terms = Terms(shipping_instructions=candidate.instructions, carrier_service=candidate.service)
    result = (await ctx.call(screen, terms, terms.model_dump_json())).output
    if result.disposition != "compatible":
        # Retain the highest-value exception without growing the loop state with the queue.
        exception = state.first_exception or ExceptionDetail(load_id=candidate.load_id, reason=result.reason)
        return Continue(Selection(first_exception=exception))
    return Stop(
        Selection(
            first_exception=state.first_exception,
            load_id=candidate.load_id,
            net_savings_cents=candidate.net_savings_cents,
        )
    )


@app.action(key=lambda reservation: reservation.lane)
async def standby(reservation: Reservation) -> Reservation:
    print("Reserve standby trailer", reservation.lane, "for", reservation.load_id)
    return reservation


@standby.update
async def reassign(previous: Reservation, reservation: Reservation) -> Reservation:
    print("Reassign trailer", reservation.lane, "from", previous.load_id, "to", reservation.load_id)
    return reservation


@standby.undo
async def release(reservation: Reservation) -> None:
    print("Release standby trailer", reservation.lane)


@app.workflow(over=lanes, uses=[select_load], maintain=[standby])
async def recover(ctx: Ctx, row: Lane) -> Selection:
    winner = await ctx.loop(select_load, init=Selection(), inputs=row.lane)
    if winner.load_id is not None:
        await ctx.maintain(standby, Reservation(lane=row.lane, load_id=winner.load_id))
    return winner
