"""Let a model pick a substitute part, and let the ledger decide when to buy it.

The model reads a supplier bulletin once and proposes a part with a top price. The workflow
checks the part against the approved list. The purchase then waits for the price, the stock
and the budget, and nobody asks the model again.
"""

from pydantic import BaseModel

from examples.agents import provider
from examples.agents.restock.script import reply
from mz_workflows import App, Ctx, Live, wait_for


class Shortage(BaseModel):
    id: str
    team: str
    part: str
    units: int
    bulletin: str
    approved: list[str]
    ceiling: int


class Offer(BaseModel):
    part: str
    cents: Live
    units: Live


class Budget(BaseModel):
    team: str
    cents: Live


class Purchase(BaseModel):
    shortage: str
    team: str
    part: str
    units: int
    at_most: int


class Choice(BaseModel):
    reason: str


app = App("restock-1")
shortages = app.view("app.shortages", "id", Shortage)
offers = app.view("app.offers", "part", Offer)
budgets = app.view("app.budgets", "team", Budget)
model = app.model("model", provider.adapter(reply))
stock = app.pool("stock", over=offers, limit="units")
spend = app.pool("spend", over=budgets, limit="cents")


@app.allocation(key=lambda p: p.shortage, wait=True)
def purchase(p: Purchase):
    price = offers.live(p.part).cents
    yield wait_for(price <= p.at_most)
    yield stock.take(p.part, p.units)
    yield spend.take(p.team, price * p.units)


@app.tool(proposes=purchase)
def buy(case: Shortage, part: str, at_most: int) -> Purchase:
    """Propose one purchase, at no more than this many cents for each unit."""
    # The case sets the team, the amount and the highest price. The model cannot raise any of them.
    return Purchase(shortage=case.id, team=case.team, part=part, units=case.units, at_most=min(at_most, case.ceiling))


buyer = app.agent(
    "buyer",
    case=Shortage,
    model=model,
    output=Choice,
    instructions="Find a substitute for the part in the bulletin. Propose one purchase at a fair top price. "
    "Propose nothing if the bulletin names no substitute.",
    tools=[buy],
)


@app.workflow(over=shortages, uses=[buyer], commit=[purchase])
async def restock(ctx: Ctx, case: Shortage) -> str:
    run = await ctx.freeze(buyer, case, f"Part {case.part}. Bulletin: {case.bulletin}")
    for proposal in run.proposed(purchase)[:1]:
        if proposal.part in case.approved:
            await ctx.commit(purchase, proposal)
            return proposal.part
    return "needs a person"
