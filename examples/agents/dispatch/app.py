"""Find a dock and a carrier for each load. Docks fill up and carriers say no.

The agent acts and reacts. The ledger keeps it within the docks and to one booking for a load,
whatever the model asks for.
"""

from pydantic import BaseModel

from examples.agents import provider
from examples.agents.dispatch.script import reply
from mz_workflows import App, Ctx, EffectFailed, Live, wait_for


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
    dock: str | None
    carrier: str | None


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


def one_carrier(tender: Tender):
    yield wait_for(booked.count(tender.load) <= 0)
    yield booked.add(tender.load, when="done")


@app.action(key=lambda tender: f"{tender.load}/{tender.carrier}", rules=one_carrier)
async def tender(t: Tender) -> str:
    print("Offer", t.load, "to", t.carrier)
    if t.carrier == "Northway":
        raise EffectFailed("Northway has no truck on this lane")
    return f"{t.carrier}-{t.load}"


@app.tool(maintain=[reserve])
async def hold_dock(ctx: Ctx, case: Load, dock: str) -> Slot:
    """Hold a dock for this load. It is released if the load is withdrawn."""
    return await ctx.maintain(reserve, Slot(load=case.id, dock=dock))


@app.tool(commit=[tender])
async def book_carrier(ctx: Ctx, case: Load, carrier: str) -> str:
    """Offer this load to a carrier and get a booking number. A booking is final."""
    return await ctx.commit(tender, Tender(load=case.id, carrier=carrier))


dispatcher = app.agent(
    "dispatcher",
    over=loads,
    prompt=lambda load: f"Docks: {load.site_docks}. Carriers: {load.carriers}. Notes: {load.notes}",
    model=model,
    output=Plan,
    instructions="Hold one dock, then book one carrier. Follow the order given. If one is refused, try the "
    "next. Report what you got, and null for what you could not get.",
    tools=[hold_dock, book_carrier],
    maintain=[reserve],
    commit=[tender],
)
