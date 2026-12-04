"""A support chat on `mz_workflows.agents`: one `run_agent` call per user message, one case per conversation.

    body:  ctx.each over messages  ->  run_agent (get_order, search, escalate)  ->  send the reply (commit)

Each user message is an event on the case and one iteration of `ctx.each`. An
iteration is fixed once it ends, so a new message runs only its own turn. The
conversation is carried from turn to turn: each `run_agent` call gets the
messages the previous one returned, plus the new message, and the loop's state
holds them.

The entries, built for each turn:

- `Read(orders, where={"customer_id": convo.customer_id}, fields=...)`. The
  customer names an order in their own words, so the model supplies the order
  ID. `where` shows it this customer's orders and no others: asked about
  somebody else's order, it is told "no such row", exactly as for an order
  that does not exist.
- `search`, a `@observable`, bare.
- `Commit(escalate, bind={"conversation": ..., "turn": ...})`. A hand-off to a
  person, once per turn, with the model's reason. It is a commit because a
  hand-off is a fact once sent. A `Maintain` entry is allowed in an iteration
  too, and what the iteration declares is fixed once it seals: a sealed
  iteration never runs again. `Maintain` is refused only in a step.

The reply is the model's final text, and the body commits it. The model has no
entry for sending: it can read, search and escalate, and whatever it ends with
is sent once for the turn.

`on_limit=SORRY` gives a turn that does not finish a reply to send. Without
it the loop raises AgentTurnLimitError, a NoDecision: the run would decide
nothing, which leaves the customer without an answer and the conversation
where it was.

Cases are started from code: `client.start("support_chat", conversation_id, {...})`,
then `client.send("support_chat", conversation_id, "message", {"text": ...})`.

The model is a deterministic stand-in, `chat_moves`.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Any

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import Ctx, Endpoint, Idempotent, Workflow, action, observable, view
from mz_workflows.agents import Commit, Read, run_agent
from mz_workflows.agents.testing import Turn

MAX_HOPS = 4  # Model turns per user message, at most.
SORRY = "Sorry, I could not work that out. A colleague will follow up."


class Conversation(BaseModel):
    customer_id: str
    name: str


class Order(BaseModel):
    customer_id: str
    status: str
    tracking_no: str | None


class Hit(BaseModel):
    title: str
    text: str


class Message(BaseModel):
    conversation: str
    turn: int
    text: str


class Escalation(BaseModel):
    conversation: str
    turn: int
    reason: str = Field(description="Why a person should take over, in one line.")


orders = view("support.orders", key="order_id", row=Order)

KB = {
    "returns": "Items can be returned within 30 days of delivery for a full refund.",
    "shipping": "We ship to the US and Canada. Canadian orders take 5 to 8 business days.",
}
OUTBOX: list[dict] = []
ESCALATIONS: list[dict] = []
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.


def chat_moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model. It looks up an order the customer names, hands a lost order to a person,
    searches the knowledge base for any other question, and acknowledges the rest."""
    text = turn.brief
    named = re.search(r"\bo-\d+", text)
    if named and "get_order" not in turn.seen:
        return [("get_order", {"order_id": named.group()})]
    if named:
        order = turn.seen["get_order"]
        if order == "no such row":
            return f"I can't find an order {named.group()} on your account."
        if order["status"] == "lost" and "escalate" not in turn.seen:
            return [("escalate", {"reason": f"{named.group()} is lost and the customer asked for help"})]
        if order["status"] == "lost":
            return f"I'm sorry, {named.group()} was lost in transit. I've asked a colleague to take over."
        return f"Order {named.group()} is {order['status']}, tracking number {order['tracking_no']}."
    if "?" in text and "search" not in turn.seen:
        return [("search", {"query": text})]
    if "?" in text:
        hits = turn.seen["search"]
        return f"From our help center: {hits[0]['text']}" if hits else "I don't have an answer to that."
    return "Glad to help. Goodbye!" if "bye" in text.lower() else "Noted."


LLM = model("llm.support", chat_moves, version="support-stand-in-1", asked=PROMPTS, latest=True)

wf = Workflow("support_chat")


@observable("kb.search", version="1", description="Search the help center. Returns the best-matching articles.")
async def search(query: str) -> list[Hit]:
    """A toy search: an article matches when a query word of four or more letters starts one of its words."""
    words = [w for w in query.lower().strip("?").split() if len(w) >= 4]
    hits = []
    for title, text in KB.items():
        vocabulary = text.lower().replace(".", "").replace(",", "").split()
        if any(v.startswith(w) for w in words for v in vocabulary):
            hits.append(Hit(title=title, text=text))
    return hits[:2]


ONCE = Idempotent(ttl=timedelta(hours=1))


@action("chat.send", key=("conversation", "turn"), settle=timedelta(milliseconds=500), idempotency=ONCE)
async def send(args: Message, idempotency_key: str) -> None:
    OUTBOX.append(args.model_dump())


@action(
    "chat.escalate",
    key=("conversation", "turn"),
    settle=timedelta(milliseconds=500),
    idempotency=ONCE,
    detail=("reason",),
    description="Hand this conversation to a person on the support team.",
)
async def escalate(args: Escalation, idempotency_key: str) -> None:
    ESCALATIONS.append(args.model_dump())


GOODBYES = ("bye", "thanks, bye")


@wf.run
async def converse(ctx: Ctx, convo: Conversation) -> dict:
    instructions = f"You help {convo.name} with their orders. Look an order up before you talk about it."
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for turn in turns:
        result = await run_agent(
            ctx,
            LLM,
            [*turn.state, {"role": "user", "content": turn.item["text"]}],
            instructions=instructions,
            max_turns=MAX_HOPS,
            on_limit=SORRY,
            tools=[
                Read(
                    orders,
                    where={"customer_id": convo.customer_id},
                    fields=("status", "tracking_no"),
                    name="get_order",
                    description="One of this customer's orders: its status and tracking number.",
                ),
                search,
                Commit(escalate, bind={"conversation": ctx.key, "turn": turn.index}),
            ],
        )
        ctx.commit(send, Message(conversation=ctx.key, turn=turn.index, text=result.output))
        # A turn cut off at the limit ends on tool results: the reply that was sent closes it.
        cut_off = [] if result.completed else [{"role": "assistant", "content": result.output}]
        turn.state = [*result.messages, *cut_off]
    # The loop's state holds the conversation. Reading every event instead would cost each run all of it.
    said = [m["content"] for m in turns.state if m["role"] == "user" and isinstance(m["content"], str)]
    if not said or said[-1].strip().lower() not in GOODBYES:
        await ctx.sleep(timedelta(days=1), name="conversation")  # A new message runs its turn instead.
    return ctx.end({"turns": len(said)})


ENDPOINT = Endpoint(
    [wf], actions=[send, escalate], observables=[LLM, search], views=[orders], code_version="agent-assistant-1"
)
