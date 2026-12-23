"""Food and chemicals never share a trailer, even if both arrive at once."""

from typing import Literal

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Live, Proposal, ReadCtx, require


class Trailer(BaseModel):
    pallets: Live


class Load(BaseModel):
    trailer: str
    cargo: Literal["food", "chemicals"]
    pallets: PositiveInt


app = App("trailers")
trailers = app.view("app.trailers", "id", Trailer)
loads = app.view("app.loads", "id", Load)
space = app.pool("space", over=trailers, limit="pallets")
aboard = app.counter("aboard")


def compatible(load: Load):
    other = "chemicals" if load.cargo == "food" else "food"
    yield require(aboard.count(f"{load.trailer}/{other}") <= 0)
    yield aboard.add(f"{load.trailer}/{load.cargo}")
    yield space.take(load.trailer, load.pallets)


@app.decision(over=loads, rules=compatible)
def assign(ctx: ReadCtx, load: Load) -> Proposal[str]:
    return Proposal("loaded", otherwise="left behind")
