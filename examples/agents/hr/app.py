"""An HR assistant under contextual security: a policy written as a recursive view decides, live,
what the model may read and ask for on behalf of the person it is talking to.

    policy (SQL):  org hierarchy (WITH MUTUALLY RECURSIVE) x roles x security groups x domain policies
                   ->  hr.worker_authorization: one row per (user, domain, permission, worker)
    body:          ctx.each over messages  ->  run_agent (find_worker, get_compensation, set_salary)

"Contextual security" is Workday's term for access that follows from where a person sits in an
organization and which roles they hold: a manager may view the compensation of the workers in
their organization and every organization under it. The policy here has that shape. It lives in
Materialize, in `demo.py`: a `WITH MUTUALLY RECURSIVE` view closes the organization tree, and
`hr.worker_authorization` joins it with role assignments, security groups and domain policies
into an access list. Nothing in this file evaluates the policy. It reads whether a grant is there.

`CAN = Policy(grants)` turns that access list into guards:

- `Read(compensation, fields=..., permit=...)`. The model supplies a worker, and may read their pay only when
  the person in the conversation holds View on them. Otherwise it is told "no such row", as for
  a worker who does not exist, and the row is not read.
- `Commit(set_salary, ..., check=CAN.check(...))`. Asking for a change needs Modify, when the model asks.
- `CAN.guard(set_salary, ...)`. The change needs Modify again when it would be sent. It is the
  action's gate check, so it is asked again when the policy changes: a change whose grant was
  revoked while it waited is held, and goes when the grant returns.

Because a grant is read like any row, the policy is live. Move an organization, end a role
assignment, or edit a domain policy, and the access list changes. Then:

- the next lookup follows the new policy;
- what earlier turns of the conversation read under a grant that has gone is withdrawn from what
  the model is shown, with the answers it gave from it. A conversation is context, and context
  read under a grant must not outlive the grant. Without this the model could repeat a salary
  from its own transcript after the manager lost access to it;
- a reply already sent stays sent. Nothing can take back what a person has read.

The model is a deterministic stand-in, `hr_moves`. It answers "remind me" from its transcript when
it can, as a real model would, which is what the withdrawal is for.
"""

from __future__ import annotations

import json
import re
from datetime import timedelta
from typing import Any

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import Budget, Ctx, Endpoint, Idempotent, Rate, Workflow, action, view
from mz_workflows.agents import Commit, Policy, Read, run_agent
from mz_workflows.agents.testing import Turn

MAX_HOPS = 6
SORRY = "Sorry, I could not work that out."
DOMAIN = "Worker Data: Compensation"
SETTLE = timedelta(seconds=20)  # Long enough for the demo to change the policy while a change waits.


class Conversation(BaseModel):
    user_name: str  # The login the assistant acts for. Every grant is this person's.


class Worker(BaseModel):
    worker_id: str
    name: str
    sup_org_id: str
    location: str


class Compensation(BaseModel):
    salary: int
    currency: str


class Grant(BaseModel):
    permission: str


class SalaryChange(BaseModel):
    conversation: str
    turn: int
    requested_by: str
    worker_id: str = Field(description="The worker's ID, from find_worker.")
    salary: int = Field(description="The new yearly salary, in the worker's currency.")


class Message(BaseModel):
    conversation: str
    turn: int
    text: str


directory = view("hr.directory", key="name_key", row=Worker)
compensation = view("hr.worker_compensation", key="worker_id", row=Compensation)
grants = view("hr.worker_authorization", key="grant_id", row=Grant)

# The policy: a row of hr.worker_authorization, keyed user|domain|permission|worker, is a grant.
CAN = Policy(grants)

OUTBOX: list[dict] = []
APPLIED: list[dict] = []  # Salary changes the payroll system received.
PROMPTS: list[dict] = []  # Every request the model was asked.


def hr_moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model: finds the worker the message names, then reads or changes their pay.
    Asked to be reminded, it answers from what it said before when its transcript still holds it."""
    text = turn.brief
    named = re.search(r"\b(Ana|Bo|Maria|Pat)\b", text)
    assert named is not None, text
    name = named.group(1)
    said = re.search(rf"{name} earns (\d+ \w+)", json.dumps(turn.request["messages"]))
    if "remind" in text.lower() and said:
        return f"As I said, {name} earns {said.group(1)}."
    if "find_worker" not in turn.seen:
        return [("find_worker", {"name_key": name.lower()})]
    worker = turn.seen["find_worker"]["worker_id"]
    change = re.search(r"salary to (\d+)", text)
    if change and "set_salary" not in turn.seen:
        return [("set_salary", {"worker_id": worker, "salary": int(change.group(1))})]
    if change:
        if "set_salary" in turn.errors:
            return f"I can't change {name}'s salary: {turn.seen['set_salary']}"
        return f"I've asked for {name}'s salary to be set to {change.group(1)}."
    if "get_compensation" not in turn.seen:
        return [("get_compensation", {"worker_id": worker})]
    pay = turn.seen["get_compensation"]
    if pay == "no such row":
        return f"I can't share compensation for {name}."
    return f"{name} earns {pay['salary']} {pay['currency']}."


LLM = model("llm.hr", hr_moves, version="hr-stand-in-1", asked=PROMPTS, latest=True)

wf = Workflow("hr_assistant")
ONCE = Idempotent(ttl=timedelta(hours=1))


@action("chat.reply", key=("conversation", "turn"), settle=timedelta(milliseconds=500), idempotency=ONCE)
async def send(args: Message, idempotency_key: str) -> None:
    OUTBOX.append(args.model_dump())


@action(
    "hr.set_salary",
    key=("conversation", "turn", "worker_id"),
    settle=SETTLE,
    idempotency=ONCE,
    # The model names the worker, so it decides how many changes there are. This is the limit on that.
    budget=Budget(per=("requested_by",), rate=Rate(5, per=timedelta(hours=1)), on_exceed="fail"),
    description="Set a worker's salary.",
)
async def set_salary(args: SalaryChange, idempotency_key: str) -> None:
    APPLIED.append({"worker_id": args.worker_id, "salary": args.salary, "requested_by": args.requested_by})


# Whoever declares it, and whenever it would be sent: no Modify grant, no change.
CAN.guard(set_salary, lambda change: CAN.permit(change.requested_by, DOMAIN, "Modify", change.worker_id))


@wf.run
async def converse(ctx: Ctx, convo: Conversation) -> dict:
    user = convo.user_name
    instructions = (
        f"You are an HR assistant helping {user}. Find a worker before you look up or change anything "
        f"about them. Share only what the tools return. If a lookup finds no row, say you cannot share it."
    )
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
                    directory,
                    fields=("worker_id", "name", "sup_org_id", "location"),
                    name="find_worker",
                    description="Find a worker by first name, in lower case: their ID, organization and location.",
                ),
                Read(
                    compensation,
                    fields=("salary", "currency"),
                    name="get_compensation",
                    permit=lambda worker: CAN.permit(user, DOMAIN, "View", worker),
                    description="A worker's salary and its currency.",
                ),
                Commit(
                    set_salary,
                    bind={"conversation": ctx.key, "turn": turn.index, "requested_by": user},
                    model_chooses_key=("worker_id",),
                    check=CAN.check(lambda change: CAN.permit(user, DOMAIN, "Modify", change.worker_id)),
                    approval="comp",
                ),
            ],
        )
        ctx.commit(send, Message(conversation=ctx.key, turn=turn.index, text=result.output))
        cut_off = [] if result.completed else [{"role": "assistant", "content": result.output}]
        turn.state = [*result.messages, *cut_off]
    return {"turns": len(turns.state)}


ENDPOINT = Endpoint(
    [wf],
    actions=[send, set_salary],
    observables=[LLM],
    views=[directory, compensation, grants],
    code_version="agent-hr-1",
)
