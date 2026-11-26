"""A support chat assistant: an agent loop with a tool the model can call, one case per conversation.

Each user message is an event on the case, and each message is one iteration of
`ctx.each`: an agent loop that searches the knowledge base and replies. An
iteration is fixed once it ends, so a new message runs only its own turn, and
the replies to earlier turns are never re-derived. Replies are committed
effects keyed by (conversation, turn), so each is sent once and stays sent.

The conversation stays live for new messages until the user says goodbye, or
for a day, then ends with `ctx.end`.

Cases are started from code: `client.start("assistant", conversation_id, {...})`,
then `client.send("assistant", conversation_id, "message", {"text": ...})`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Workflow, action, observation

MAX_HOPS = 4  # Model decisions per user message, at most.


class Conversation(BaseModel):
    user: str


class Decision(BaseModel):
    kind: Literal["search", "reply"]
    query: str | None = None
    text: str | None = None


class Hit(BaseModel):
    title: str
    text: str


class Message(BaseModel):
    conversation: str
    turn: int
    text: str


KB = {
    "returns": "Items can be returned within 30 days of delivery for a full refund.",
    "shipping": "We ship to the US and Canada. Canadian orders take 5 to 8 business days.",
    "warranty": "Appliances carry a two-year warranty against manufacturing defects.",
}
OUTBOX: list[dict] = []
PROMPTS: list[list[dict]] = []  # Every transcript the model was asked, so the demo can count what was paid for.


def llm(messages: list[dict]) -> Any:
    """A stand-in model: searches for a question, answers from a search result, acknowledges anything else."""
    PROMPTS.append(messages)
    last = messages[-1]
    if last["role"] == "user":
        if "?" in last["content"]:
            return {"kind": "search", "query": last["content"]}
        return {"kind": "reply", "text": "Glad to help. Goodbye!" if "bye" in last["content"].lower() else "Noted."}
    if last["role"] == "tool":
        return {"kind": "reply", "text": f"From our help center: {last['content']}"}
    raise ValueError(f"unexpected transcript ending in {last['role']}")


wf = Workflow("assistant")


@observation("kb.search", version="1")
async def search(query: str) -> list[Hit]:
    """A toy search: an article matches when a query word of four or more letters
    starts one of its words ("return" finds "returned")."""
    words = [w for w in query.lower().strip("?").split() if len(w) >= 4]
    hits = []
    for title, text in KB.items():
        vocabulary = text.lower().replace(".", "").replace(",", "").split()
        if any(v.startswith(w) for w in words for v in vocabulary):
            hits.append(Hit(title=title, text=text))
    return hits[:2]


@observation("llm.decide", version="fake-1")
async def decide(messages: list[dict]) -> Decision:
    """The model, asked through an observation: its answer is recorded per case and reused while the transcript
    is unchanged. Bump `version` when the model or its settings change, so recorded answers are asked again."""
    return llm(messages)


@action(
    "chat.send",
    key=("conversation", "turn"),
    settle=timedelta(milliseconds=500),
    idempotency=Idempotent(ttl=timedelta(hours=1)),
)
async def send(args: Message, idempotency_key: str) -> None:
    OUTBOX.append(args.model_dump())


GOODBYES = ("bye", "thanks, bye")


@wf.run
async def converse(ctx: Ctx, convo: Conversation) -> dict:
    conversation = ctx.key
    system = {
        "role": "system",
        "content": f"You help {convo.user} with orders. Search the knowledge base before answering.",
    }
    turns = ctx.each("turns", ctx.events("message"), init=[system])
    async for turn in turns:
        transcript = [*turn.state, {"role": "user", "content": turn.item["text"]}]
        for _ in range(MAX_HOPS):
            decision = await ctx.observe(decide, transcript)
            if decision.kind == "search":
                hits = await ctx.observe(search, decision.query)
                transcript.append({"role": "tool", "content": "; ".join(h.text for h in hits) or "no results"})
                continue
            if decision.text is None:
                raise ValueError("the model chose to reply but wrote no text")
            transcript.append({"role": "assistant", "content": decision.text})
            ctx.commit(send, Message(conversation=conversation, turn=turn.index, text=decision.text))
            break
        turn.state = transcript
    # The loop's state holds the conversation. Reading every message instead would cost each run all of it.
    said = [m["content"] for m in turns.state if m["role"] == "user"]
    if not said or said[-1].strip().lower() not in GOODBYES:
        await ctx.sleep(timedelta(days=1), name="conversation")  # A new message runs its turn instead.
    return ctx.end({"turns": len(said)})


ENDPOINT = Endpoint([wf], actions=[send], observations=[search, decide], code_version="assistant-1")
