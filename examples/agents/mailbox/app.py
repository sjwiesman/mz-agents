"""A sealed response and an acknowledged post for each immutable turn."""

import json

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import App, Budget, Continue, Ctx, Operation, Stop
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent
from mz_workflows.journal import Entry, Journal, Stream

app = App("mailbox-1")
inbox = Journal(app)


class Answer(BaseModel):
    text: str = Field(min_length=1, max_length=160)


class Post(BaseModel):
    message: Entry
    answer: Answer


@app.observable(version=provider.VERSION, calls=Budget("thread", 3, 600_000), retry=provider.RETRY)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


assistant = Agent(
    "assistant",
    model,
    Entry,
    Answer,
    "Answer the user's message in one short sentence, at most 160 characters. "
    "Use only this thread's previous reply for context. Preserve any supplied project name verbatim.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[assistant], observes=[model])
async def respond(ctx: Ctx, message: Entry, previous: str) -> Answer:
    prompt = json.dumps({"previous_reply": previous, "message": message.body})
    return (await run_agent(ctx, assistant, prompt, bindings=message)).output


@app.action("commit", key=lambda post: f"{post.message.stream}/{post.message.ordinal}")
async def post_reply(op: Operation[Post, str]) -> str:
    # A real delivery service must recognize the same operation on recovery.
    return op.id


async def turn(ctx: Ctx, i: int, previous: str, stream: str) -> Continue[str] | Stop[str]:
    message = inbox.get(ctx, stream, i + 1)
    if message is None:
        return Stop(previous)
    answer = await ctx.step(respond, message, previous)
    await ctx.commit(post_reply, Post(message=message, answer=answer))
    return Continue(answer.text)


@app.workflow(over=inbox.streams, reads=[inbox.entries], loops=[turn], calls=[respond], actions=[post_reply])
async def thread(ctx: Ctx, row: Stream) -> str:
    return await ctx.loop("turns", init="", inputs=row.stream, transition=turn)
