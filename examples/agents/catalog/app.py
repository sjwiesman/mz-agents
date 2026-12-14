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


app = App("catalog-2")
guides = app.view("app.guides", "museum", Guide)
entries = app.view("app.entries", "entry_id", Entry)


@app.observable(version=provider.VERSION, calls=Budget("catalog", 6, 600_000), retry=provider.RETRY)
async def researcher(request: Request) -> Reply:
    # Only the link needs a routing decision. Once the tool returns a
    # room, remove lookup from the provider request to require a final answer.
    if request.history:
        entry = Entry.model_validate(request.history[-1].result)
        if entry.kind == "room":
            request = request.model_copy(
                update={"tools": {}, "instructions": "Set room to the exact content of the last tool result."}
            )
    return await provider.complete(request)


async def lookup(ctx: Ctx, guide: Guide, args: Lookup) -> Entry:
    # A model can choose a public slug. The application binds the collection.
    return ctx.rows(entries)[f"{guide.museum}/{args.slug}"]


guide_agent = Agent(
    "guide",
    researcher,
    Guide,
    Finding,
    "On turn 1 call lookup with slug 'featured'. On turn 2, follow the link from the tool result and "
    "call lookup with the slug in content. When it is a room, return content verbatim as room.",
    (Tool("lookup", Lookup, lookup, "Read one entry from this museum's catalog."),),
    # Each entry contains all the information needed for the next hop.
    limits=Limits(turns=3, calls=2, history=1),
)


@app.workflow(over=guides, reads=[entries], loops=[guide_agent], observes=[researcher])
async def directions(ctx: Ctx, guide: Guide) -> Finding:
    return (await run_agent(ctx, guide_agent, "Where is the featured exhibit?", bindings=guide)).output
