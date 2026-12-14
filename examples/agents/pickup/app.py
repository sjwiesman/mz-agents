"""Keep a private calendar block in sync with school notices, traffic and meetings."""

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


class Notice(BaseModel):
    event: str
    day: str
    text: str


class Pickup(BaseModel):
    entrance: Literal["gym", "library"]
    local_time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$", description="24-hour pickup time, HH:MM")


class Reading(BaseModel):
    pickup: Pickup | None


class Drive(BaseModel):
    minutes: int = Field(ge=0)


class Meeting(BaseModel):
    start: datetime
    end: datetime


class Calendar(BaseModel):
    meetings: list[Meeting]


class Block(BaseModel):
    event: str
    entrance: str
    leave_at: str
    pickup_at: str
    conflict: bool


app = App("pickup-1")
notices = app.view("app.notices", "event", Notice)
traffic = app.view("app.traffic", "entrance", Drive)
calendar = app.view("app.calendar", "day", Calendar)


@app.observable(version=provider.VERSION, calls=Budget("notices", 3, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


planner = Agent(
    "planner",
    model,
    Notice,
    Reading,
    "Keep the family calendar up to date from school announcements. "
    "Use the latest confirmed pickup time and entrance. Leave pickup empty if either is unclear.",
    limits=Limits(turns=1, calls=0),
)


@app.action(key=lambda block: block.event)
async def mark_calendar(block: Block) -> Block:
    print("Add private calendar block", block)
    return block


@mark_calendar.update
async def reschedule(previous: Block, block: Block) -> Block:
    print(f"Move {block.event} from {previous.leave_at} to {block.leave_at} for the {block.entrance}")
    return block


@mark_calendar.undo
async def clear(block: Block) -> None:
    print("Remove private calendar block", block.event)


@app.action(key=str)
async def flag_conflict(event: str) -> str:
    print("Add a private task to arrange pickup coverage for", event)
    return event


@flag_conflict.undo
async def clear_conflict(event: str) -> None:
    print("Clear coverage task for", event)


@app.workflow(over=notices, reads=[traffic, calendar], loops=[planner], maintain=[mark_calendar, flag_conflict])
async def pickup(ctx: Ctx, notice: Notice) -> Block | None:
    plan = (await run_agent(ctx, planner, notice.text, bindings=notice)).output.pickup
    if plan is None:
        return None

    # The school, commute estimates and calendar all use the same local clock.
    drive = ctx.rows(traffic)[plan.entrance]
    schedule = ctx.rows(calendar).get(notice.day)
    arrival = datetime.fromisoformat(f"{notice.day}T{plan.local_time}")
    leave = arrival - timedelta(minutes=drive.minutes + 5)
    conflict = schedule is not None and any(m.start < arrival and m.end > leave for m in schedule.meetings)
    if conflict:
        ctx.maintain(flag_conflict, notice.event)
    block = Block(
        event=notice.event,
        entrance=plan.entrance,
        leave_at=leave.isoformat(timespec="minutes"),
        pickup_at=arrival.isoformat(timespec="minutes"),
        conflict=conflict,
    )
    return await ctx.maintain(mark_calendar, block)
