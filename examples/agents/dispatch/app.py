"""Find a dock and a carrier for each load. Docks fill up, and carriers say no or do not answer.

The agent acts and reacts. The ledger keeps it within the docks and to one booking for a load,
whatever the model asks for. That holds even while nobody knows whether a carrier took the load.
"""

import asyncio
from datetime import timedelta

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.dispatch.script import reply
from mz_workflows import ActionCtx, App, Ctx, EffectFailed, EffectUnknown, Live, require


class Load(BaseModel):
    id: str
    site_docks: str
    carriers: str
    notes: str
    # Nobody shows this to the model, so an edit to it asks nothing again.
    reference: str


class Dock(BaseModel):
    dock: str
    slots: Live


class Slot(BaseModel):
    load: str
    dock: str


class Tender(BaseModel):
    load: str
    carrier: str


class Plan(BaseModel):
    dock: str | None = Field(description="The dock you hold")
    carrier: str | None = Field(description="The carrier that confirmed a booking")
    unknown: str | None = Field(description="Only the name of a carrier that may or may not have the load")


app = App("dispatch-1")
loads = app.view("app.loads", "id", Load)
docks = app.view("app.docks", "dock", Dock)
model = app.model("model", provider.adapter(reply))

room = app.pool("room", over=docks, limit="slots")
placed = app.pool("placed", limit=1)
booked = app.counter("booked")


# Each alternative has a key of its own. A refused dock stays refused until it has room, and
# the next dock is a new request.
@app.allocation(key=lambda slot: f"{slot.load}/{slot.dock}")
def reserve(slot: Slot):
    yield room.take(slot.dock, 1)
    yield placed.take(slot.load, 1)  # one dock for each load


# A booking whose outcome is unknown counts as done, so no other carrier gets the load meanwhile.
def one_carrier(tender: Tender):
    yield require(booked.count(tender.load) <= 0)
    yield booked.add(tender.load, when="done")


# What the carriers' own booking site lists.
SITE: dict[tuple[str, str], str] = {}


@app.action(
    key=lambda tender: f"{tender.load}/{tender.carrier}", rules=one_carrier, timeout=timedelta(milliseconds=500)
)
async def tender(t: Tender) -> str:
    print("Offer", t.load, "to", t.carrier)
    if t.carrier == "Northway":
        raise EffectFailed("Northway has no truck on this lane")
    if t.carrier == "Slowline":
        await asyncio.sleep(30)
    return f"{t.carrier}-{t.load}"


@tender.lookup(every=timedelta(seconds=1))
async def find_booking(ctx: ActionCtx, t: Tender) -> str:
    """The site shows a booking late, so a missing one proves nothing."""
    if number := SITE.get((t.load, t.carrier)):
        return number
    raise EffectUnknown("not on the site yet")


@app.tool(maintain=[reserve])
async def hold_dock(ctx: Ctx, case: Load, dock: str) -> Slot:
    """Hold a dock for this load. A load has one dock, so ask for another only if this one is refused."""
    return await ctx.maintain(reserve, Slot(load=case.id, dock=dock))


# A model can ask for a dock and a carrier in one turn, before it knows whether it has the dock.
# Asking for the same dock again returns the first answer, so a refused dock books nothing.
@app.tool(maintain=[reserve], commit=[tender])
async def book_carrier(ctx: Ctx, case: Load, dock: str, carrier: str) -> str:
    """Offer this load to a carrier and get a booking number. It needs the dock you hold. A booking is final."""
    await ctx.maintain(reserve, Slot(load=case.id, dock=dock))
    return await ctx.commit(tender, Tender(load=case.id, carrier=carrier))


dispatcher = app.agent(
    "dispatcher",
    over=loads,
    prompt=lambda load: f"Docks: {load.site_docks}. Carriers: {load.carriers}. Notes: {load.notes}",
    model=model,
    output=Plan,
    instructions="Hold one dock, then book one carrier. Follow the order given. If one is refused, try the "
    "next. If nobody knows whether a carrier took the load, stop there and report that carrier as unknown. "
    "Report what you got, and null for the rest.",
    tools=[hold_dock, book_carrier],
    maintain=[reserve],
    commit=[tender],
)
