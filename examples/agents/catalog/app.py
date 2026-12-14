"""A research agent follows a public catalog entry to the current exhibition room."""

from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Guide(BaseModel):
    museum: str


class Lookup(BaseModel):
    slug: Literal["featured", "maps", "prints"]


class Entry(BaseModel):
    kind: Literal["link", "room"]
    content: str


class Finding(BaseModel):
    room: str


app = App("catalog-3")
guides = app.view("app.guides", "museum", Guide)
entries = app.view("app.entries", "entry_id", Entry)


@app.observable(version=provider.VERSION, calls=Budget("catalog", 6, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def researcher(request: Request) -> Reply:
    if request.history and Entry.model_validate(request.history[-1].result).kind == "room":
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


async def lookup(ctx: Ctx, guide: Guide, args: Lookup) -> Entry:
    # A model can choose a public slug. The application binds the collection.
    return ctx.rows(entries)[f"{guide.museum}/{args.slug}"]


guide_agent = Agent(
    "guide",
    researcher,
    Guide,
    Finding,
    "You're a museum guide. Give visitors the room number as it appears on the gallery sign.",
    (
        Tool(
            "lookup", Lookup, lookup, "Find a catalog entry by slug. It lists a room number or a link to another entry."
        ),
    ),
    # Each entry contains all the information needed for the next hop.
    limits=Limits(turns=3, calls=2, history=1),
)


@app.workflow(over=guides, reads=[entries], loops=[guide_agent])
async def directions(ctx: Ctx, guide: Guide) -> Finding:
    return (await run_agent(ctx, guide_agent, "Which room is today's featured exhibit in?", bindings=guide)).output
