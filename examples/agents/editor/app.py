"""Seal a draft, keep the source and review live, and publish only reviewed text."""

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Ctx, Operation
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


class Edition(BaseModel):
    story: str
    edition: int


class Copy(BaseModel):
    revision: int
    body: str


class Headline(BaseModel):
    title: str = Field(min_length=1, max_length=100)


class Draft(Edition):
    revision: int
    title: str


class Review(Draft):
    approved: bool


class Desk(BaseModel):
    draft: Draft
    status: str


app = App("editor-1")
editions = app.view("app.editions", "story", Edition)
stories = app.view("app.stories", "story", Copy)
reviews = app.view("app.reviews", "story", Review)


@app.observable(version=provider.VERSION, calls=Budget("headlines", 2, 600_000), retry=provider.RETRY)
async def writer(request: Request) -> Reply:
    return await provider.complete(request)


editor = Agent(
    "editor",
    writer,
    Edition,
    Headline,
    "Write a factual headline under 100 characters for the supplied museum announcement.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(reads=[stories], loops=[editor], observes=[writer])
async def compose(ctx: Ctx, edition: Edition) -> Draft:
    story = ctx.rows(stories)[edition.story]
    decision = await run_agent(ctx, editor, story.body, bindings=edition)
    return Draft(story=edition.story, edition=edition.edition, revision=story.revision, title=decision.output.title)


@app.action("commit", key=lambda draft: f"{draft.story}/{draft.edition}")
async def publish(op: Operation[Draft, str]) -> str:
    return f"published/{op.key}"


@app.workflow(over=editions, reads=[stories, reviews], calls=[compose], actions=[publish])
async def desk(ctx: Ctx, row: Edition) -> Desk:
    draft = await ctx.step(compose, row)
    # The frozen draft is exactly what a reviewer saw. A correction requires
    # a new edition even when it arrives in the same batch as an approval.
    current = ctx.rows(stories).get(row.story)
    if current is None or current.revision != draft.revision:
        return Desk(draft=draft, status="stale")

    review = ctx.rows(reviews).get(row.story)
    expected = Review(**draft.model_dump(), approved=True)
    if review != expected:
        return Desk(draft=draft, status="needs review")
    return Desk(draft=draft, status=await ctx.commit(publish, draft))
