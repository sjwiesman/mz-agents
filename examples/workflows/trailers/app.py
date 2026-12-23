"""Food and chemicals never share a trailer, even if both arrive at once."""

from typing import Literal

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Ctx, require


class Trailer(BaseModel):
    pallets: int


class Load(BaseModel):
    trailer: str
    cargo: Literal["food", "chemicals"]
    pallets: PositiveInt


app = App("trailers")
trailers = app.view("app.trailers", "id", Trailer, live=["pallets"])
loads = app.view("app.loads", "id", Load)
space = app.pool("space", over=trailers, limit="pallets")
aboard = app.counter("aboard")


def compatible(load: Load):
    other = "chemicals" if load.cargo == "food" else "food"
    yield require(aboard.count(f"{load.trailer}/{other}") <= 0)
    yield aboard.add(f"{load.trailer}/{load.cargo}")
    yield space.take(load.trailer, load.pallets)


@app.workflow(over=loads, final=True, rules=compatible)
async def assign(ctx: Ctx, load: Load) -> str:
    return ctx.finalize("loaded", otherwise="left behind")
