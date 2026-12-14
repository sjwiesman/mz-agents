"""Seal and deliver one reply per message in conversation order."""

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import ActionCtx, App, Budget, Continue, Ctx, Stop
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


class Conversation(BaseModel):
    conversation_id: str


class Message(Conversation):
    position: int
    body: str


class Answer(BaseModel):
    text: str = Field(min_length=1, max_length=160)


class Post(BaseModel):
    message: Message
    answer: Answer


app = App("mailbox-2")
conversations = app.view("app.conversations", "conversation_id", Conversation)
messages = app.view("app.messages", "message_id", Message)


@app.observable(version=provider.VERSION, calls=Budget("thread", 3, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


assistant = Agent(
    "assistant",
    model,
    Message,
    Answer,
    "You're a project assistant. Keep replies brief and include the project code in meeting titles.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[assistant])
async def respond(ctx: Ctx, message: Message, previous: str) -> Answer:
    prompt = f'You said "{previous}"\n\n{message.body}' if previous else message.body
    return (await run_agent(ctx, assistant, prompt, bindings=message)).output


@app.action(key=lambda post: f"{post.message.conversation_id}/{post.message.position}")
async def post_reply(op: ActionCtx, target: Post) -> str:
    return op.id


async def turn(ctx: Ctx, i: int, previous: str, conversation_id: str) -> Continue[str] | Stop[str]:
    message = ctx.rows(messages).get(f"{conversation_id}/{i + 1}")
    if message is None:
        return Stop(previous)
    answer = await ctx.step(respond, message, previous)
    await ctx.commit(post_reply, Post(message=message, answer=answer))
    return Continue(answer.text)


@app.workflow(over=conversations, reads=[messages], loops=[turn], calls=[respond], commit=[post_reply])
async def thread(ctx: Ctx, row: Conversation) -> str:
    return await ctx.loop("turns", init="", inputs=row.conversation_id, transition=turn)
