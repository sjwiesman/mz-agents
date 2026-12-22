"""Rebook stranded parties onto scarce seats.

The agent reads each party's note once and returns what the party can accept. Trusted code walks the
feasible itineraries, and the engine decides which seat requests fit.
"""

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.ambient import Undecided, agent, keep_standing
from mz_workflows import App, Budget, Continue, Ctx, EffectFailed, Stop
from mz_workflows.agents import Reply, Request


class Itinerary(BaseModel):
    option: str
    legs: list[str]


class Option(Itinerary):
    overnight: bool


class Note(BaseModel):
    note: str


class Party(Note):
    party: str
    size: int
    accepted: Itinerary | None


class Needs(BaseModel):
    max_connections: int = Field(ge=0)
    overnight_ok: bool


class Search(BaseModel):
    party: str
    size: int
    needs: Needs


class Flight(BaseModel):
    seats: int


class Block(Itinerary):
    party: str
    size: int


class Offer(BaseModel):
    status: str
    option: str | None = None


app = App("storm-1")
parties = app.view("app.stranded", "party", Party)
options = app.view("app.options", "position", Option)
flights = app.view("app.flights", "flight", Flight)
seats = app.capacity(over=flights, limit="seats")


@app.observable(version=provider.VERSION, calls=Budget("storm", 40, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


# The agent never sees prices, ranks or remaining seats, so competing parties do not wake it.
reader = agent(
    app,
    "reader",
    shows=Note,
    gives=Needs,
    model=model,
    instructions="Read a stranded traveller's note. State the most connections they can manage and "
    "whether an overnight delay is acceptable. Assume one connection and no overnight if unstated.",
)


@app.allocation(key=lambda block: f"{block.party}/{block.option}")
def reserve(block: Block):
    # The whole party moves together on every leg or not at all.
    for leg in block.legs:
        yield seats.consume(leg, block.size)


async def consider(ctx: Ctx, i: int, offer: Offer, search: Search) -> Continue[Offer] | Stop[Offer]:
    option = ctx.rows(options).get(f"{search.party}/{i + 1}")
    if option is None:
        return Stop(offer)
    if len(option.legs) - 1 > search.needs.max_connections or (option.overnight and not search.needs.overnight_ok):
        return Continue(offer)
    try:
        # A refused request stays declared. If seats open later, the better option wins and this
        # loop stops earlier, which releases the option it had settled for.
        await ctx.maintain(reserve, Block(party=search.party, size=search.size, option=option.option, legs=option.legs))
    except EffectFailed:
        return Continue(offer)
    return Stop(Offer(status="offered", option=option.option))


@app.workflow(over=parties, reads=[options], calls=[reader], loops=[consider], maintain=[reserve], commit=[reserve])
async def rebook(ctx: Ctx, party: Party) -> Offer:
    if party.accepted:
        chosen = Block(party=party.party, size=party.size, **party.accepted.model_dump())
        try:
            await ctx.commit(reserve, chosen)
        except EffectFailed:
            return Offer(status="lapsed", option=chosen.option)
        return Offer(status="confirmed", option=chosen.option)
    needs = await ctx.compute(reader, Note(note=party.note))
    if isinstance(needs, Undecided):
        await keep_standing(ctx)
    search = Search(party=party.party, size=party.size, needs=needs)
    return await ctx.loop("options", init=Offer(status="waiting"), inputs=search, transition=consider)
