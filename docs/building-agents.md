# Build agents that respond to change

> “Drop me a line once the cash is back on my card.”

A useful agent can answer that request with one model call. It figures out what the customer wants, watches the order, and sends a single notice when the refund posts. A new tracking number, a delivery scan, and a week of silence cost no further model calls.

In this guide you'll build that [notification agent](#build-a-notification-agent), then [teach a release agent to investigate](#build-a-release-investigator) and [delegate an incident check](#delegate-a-second-investigation). You'll also see [how to keep an agent running](#keep-an-agent-running) as its inputs change.

**Run the first agent** from the repository root with Python 3.13 or later and `uv`.

```sh
uv run --isolated --locked python -m research.harness.alerts
```

```text
New request      waiting for refund
Parcel delivered waiting for refund
Refund posted    issue A17/notice/1
No reply yet     awaiting receipt
Receipt arrives  sent
Draft replayed   0 additional sends
```

The two walkthroughs use recorded model answers and simulated actions. You can run both without an API key or database. This checkout exposes the Python API under `research.harness`.

## Build a notification agent

Start with the promise you want to make. **Send one notice for the customer's current request, provided they still want to hear from you.** The order system knows when money moves. The model only needs to understand the message.

Create `notify.py` in the repository root. Add the next four Python blocks in order, or open the [complete program](../research/harness/alerts.py).

### 1. Turn the message into a judgment

A **judgment** is an async function with one input and one answer. Here the input is a message and the answer is a `Watch`. Three answers name events. Two need special handling.

| Customer says | Answer | What your agent does |
| --- | --- | --- |
| “Ping me on delivery please.” | `delivery` | Watch the delivery record |
| “Drop me a line once the cash is back on my card.” | `refund` | Watch for the refund to post |
| “Just tell me when I can buy this again.” | `stock` | Watch availability |
| “Stop messaging me about this.” | `cancel` | Retire the watch |
| “Cancel the order and refund my money.” | `ask` | Hand off a request outside the notification service |

```python
import asyncio
from dataclasses import dataclass, replace
from typing import Literal

from research.agents.inbox import POLICY, Subscription, Watch
from research.agents.model import HERE, Tape
from research.harness import Confirmed, History, Judgment, Ledger, Plan, Proposal, Terms

type Topic = Literal["delivery", "refund", "stock"]


async def classify(text: str) -> Watch:
    model = Tape(path=HERE / "inbox.json")
    return await model("watch", POLICY, text, Subscription)
```

`Subscription` defines the allowed answers. [The prompt](../research/agents/inbox.py) tells the model how to handle ambiguous requests. `Tape` replays an exact recorded question, so use the [sample messages](../research/agents/inbox.py) when experimenting offline. To use your own model, supply any async function with the signature `judge(text: str) -> Watch`. Validate its answer against the schema before returning it.

The model sees the message. Your application supplies the order, the verified recipient, and permission to contact them. A classification of `refund` can select an event to watch. It can never issue a refund.

### 2. Describe the responsibility

An agent's **responsibility** is the work that stays open across updates. Represent it with a key and a function that answers “What should happen now?” The function returns a `Plan` with a status you can show the operator and any actions worth considering.

```python
@dataclass(frozen=True)
class Order:
    id: str
    revision: int
    watch: Watch
    contact_allowed: bool
    events: frozenset[str] = frozenset()

    @property
    def key(self) -> str:
        return f"{self.id}/notice/{self.revision}"


def plan(order: Order, history: History[Topic, str]) -> Plan[str, Topic]:
    attempt = history.current(order.key)
    if attempt:
        return Plan("awaiting receipt" if attempt.outcome is None else "sent")
    if order.watch == "cancel":
        return Plan("cancelled")
    if order.watch == "ask":
        return Plan("needs clarification")
    if not order.contact_allowed:
        return Plan("contact paused")
    if order.watch not in order.events:
        return Plan(f"waiting for {order.watch}")

    notice = Proposal(order.key, order.watch)
    if history.check(notice):
        return Plan("review delivery failure")
    return Plan("ready", (notice,))
```

Two details matter here.

- **The key follows the request.** `A17/notice/1` means one notice for the first request on order A17. Increment `revision` when the customer replaces the request. Keep it unchanged when the parcel moves or the refund posts. If you use the order's update counter, each scan could authorize another notice.
- **Look for prior work first.** If the provider already accepted the notice, show `sent` even after permission changes. If a reply is outstanding, keep waiting. A definitive refusal goes to review. The planner gets a read-only `History` so it can explain each of these outcomes without sending anything.

A waiting plan is a complete answer. Return it immediately. Your application calls `plan` again when the order or receipt changes.

### 3. Check permission at the point of action

The customer can opt out between the moment you prepare a draft and the moment you send it. **Admission** is where you check the latest facts. A guard returns `None` to allow a proposal or a reason to block it.

```python
def dispatch(ledger: Ledger[Topic, str], current: Order, draft: Plan[str, Topic]):
    def allowed(p: Proposal[Topic]) -> str | None:
        if p not in plan(current, ledger.history).proposals:
            return "no longer eligible"
        return None

    return ledger.issue(draft.proposals, guards=[allowed], quote=lambda p: Terms(1), limits={})
```

Pass the latest order as `current`. The guard recomputes the eligible notice and compares it with the draft. This catches a changed topic, a withdrawn event, a superseded request, or lost permission without asking the model again.

`Terms(1)` gives this proposal a positive priority. The notification service has no shared quota in this example. `Ledger.issue` runs admission and records each accepted attempt. Only entries in `batch.issued` represent new sends. Inspect `batch.blocked` to explain why a draft went nowhere.

### 4. Follow the notice through settlement

**Settlement** records what actually happened. The proposal key identifies the notice. The attempt number identifies the particular send that a provider is answering.

```python
async def main(judge: Judgment[str, Watch] = classify):
    topic = await judge("Drop me a line once the cash is back on my card.")
    order = Order("A17", 1, topic, contact_allowed=True)
    ledger: Ledger[Topic, str] = Ledger()

    print("New request     ", plan(order, ledger.history).status)
    for label, event in [("Parcel delivered", "delivery"), ("Refund posted", "refund")]:
        order = replace(order, events=order.events | {event})
        draft = plan(order, ledger.history)
        batch = dispatch(ledger, order, draft)
        if not batch.issued:
            reason = batch.blocked[0][1] if batch.blocked else draft.status
            print(f"{label:16}", reason)
            continue

        (attempt,) = batch.issued
        print(f"{label:16}", "issue", attempt.bid.proposal.key)
        print("No reply yet    ", plan(order, ledger.history).status)
        ledger.settle(attempt.number, Confirmed("message-42"))
        print("Receipt arrives ", plan(order, ledger.history).status)
        replay = dispatch(ledger, order, draft)
        print("Draft replayed  ", len(replay.issued), "additional sends")


if __name__ == "__main__":
    asyncio.run(main())
```

Run `uv run --isolated --locked python notify.py`. Notice how `judge` runs once, while `plan` runs whenever the world changes. The last call to `dispatch` deliberately reuses the original draft. The ledger knows that notice already went out.

**Try a cancellation.** Replace `batch = dispatch(ledger, order, draft)` with the following line to simulate the customer opting out after planning. The last line of output changes to `Refund posted    no longer eligible`. No attempt is issued. Restore the original line before continuing.

```python
        batch = dispatch(ledger, replace(order, contact_allowed=False), draft)
```

If permission disappears **after** issue, keep the attempt open. Settle it with `Confirmed(receipt)` when the provider confirms delivery, or `Refused(reason)` only when the provider definitively declined it. A timeout leaves the outcome unknown. [The tests](../research/harness/test_alerts.py) cover both sides of that boundary.

The ledger here lives in memory and has one writer. The example treats issue as the send boundary. If you introduce a queue, check permission again at the actual send. No email leaves this example.

### Use your own messages

To run a live judgment, create `live.py` alongside `notify.py`. This version uses the [OpenAI adapter](../research/agents/model.py) and the same prompt and output schema as the offline run. Only the sample message goes to the model as user input.

```python
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from research.agents.inbox import POLICY, Subscription, Watch
from research.agents.model import Tape
from notify import main


async def run():
    with TemporaryDirectory() as tmp:
        model = Tape(live=True, path=Path(tmp) / "answers.json", cap=1)

        async def judge(text: str) -> Watch:
            return await model("watch", POLICY, text, Subscription)

        async with model.client:
            await main(judge)


asyncio.run(run())
```

Set `OPENAI_API_KEY` or `OPEN_AI` in your local `.env`. The optional command below makes one paid request. The reply can differ from the recording. Try replacing the sample text in `notify.py` with a delivery request. A delivery watch should fire on the first event and stay settled when the refund posts.

```sh
uv run --isolated --locked --extra openai --env-file .env python live.py
```

## Build a release investigator

> “Review the release. If it fails, check whether customers are affected.”

A release needs two checks. A breaking change can rule it out immediately. If the change is compatible, the agent needs to inspect the canary, a trial deployment that serves a small share of traffic. If either check fails, an incident specialist can investigate customer impact.

Run the [complete example](../research/harness/review.py).

```sh
uv run --isolated --locked python -m research.harness.review
```

```text
green | release ready | finished | {'release': 'Jo'}
red | release blocked -> incident ready | finished | {'checkout': 'Jo'}
waiting | release unclear | escalated | {}
```

Read the second line from left to right. The canary failed. The incident specialist found that external customers could no longer place orders. Jo can investigate checkout. The release still cannot ship.

### Stop as soon as you know enough

Use an **investigation** when one answer determines which evidence to read next. Write a function for one step. Return `Continue(state)` to take another step or `Stop(result)` to answer the caller.

Here is the [specialist's implementation](../research/harness/oncall.py). `read(i)` is a tool that returns a versioned report or `None`. `judge` sees only a question containing a rule and the matching report text.

```python
async def assess(
    rules: tuple[str, ...], read: Lookup, judge: Judgment[Question, Verdict], *, limit: int = 4
) -> Finding:
    """Read one gate at a time. Never project the roster, approval or priority to the judge."""
    if not rules:
        raise ValueError("an empty policy cannot authorize a request")

    async def advance(versions: tuple[int, ...]) -> Continue[tuple[int, ...]] | Stop[Finding]:
        position = len(versions)
        signal = read(position)
        if signal is None:
            return Stop(Finding("missing", versions))
        basis = (*versions, signal.revision)
        answer = await judge(Question(rule=rules[position], evidence=signal.text))
        if answer != "ready" or len(basis) == len(rules):
            return Stop(Finding(answer, basis))
        return Continue(basis)

    result = await investigate((), advance, limit=limit)
    if isinstance(result, Exhausted):
        return Finding("exhausted", result.state)
    return result
```

The state is a tuple of evidence revisions. Its length also tells the agent which check comes next. The result is a `Finding`. Keeping the revisions lets an approver say “I reviewed exactly these reports.”

| Result | What the caller knows |
| --- | --- |
| `ready` | All checks passed. The specialist can propose work. |
| `blocked` | A check failed. The release agent can ask about customer impact. |
| `missing` | The next report hasn't arrived. A later update may resolve it. |
| `unclear` | A report arrived, but the specialist couldn't establish the answer. |
| `exhausted` | The investigation reached its step limit. The finding includes the revisions it saw. |

`limit` counts steps in this invocation. A delegated investigation has its own limit. Waiting overnight for a report belongs to the surrounding responsibility. Return `missing` and let the next update wake the workflow.

### Give each specialist a narrow tool

To build the example yourself, start a new file named `review.py`. Copy the next two Python blocks. The first imports the investigation above and gives each specialist a different set of reports.

```python
import asyncio

from research.agents.model import Tape
from research.harness.lead import PATH, Route, lead, translate
from research.harness.oncall import (
    APPROVED,
    AVAILABLE,
    DUTIES,
    RULES,
    Kind,
    Recommendation,
    assess,
    recommend,
    recorded,
    signals,
    staff,
)


def specialists(release: str):
    judge = recorded(Tape())

    async def inspect(kind: Kind) -> Recommendation:
        if kind == "release":
            duty, evidence = DUTIES["release"], signals(release)
        else:
            duty, evidence = DUTIES["checkout"], signals("page")

        read = dict(enumerate(evidence)).get
        finding = await assess(RULES[kind], read, judge)
        return recommend(duty, finding)

    return inspect
```

`signals("red")` supplies the failing canary. `signals("page")` supplies the customer impact reports. Replace those fixtures with reads from your monitoring system. Keep those reads inside `inspect` so the incident reports are only opened if the lead asks for them.

`recommend` converts the finding to a plan. A ready incident can go to Jo or Sam. Both proposals have the same operation key, `checkout`, so the staffing desk can select at most one. A blocked release produces a finding with no assignment proposals.

## Delegate a second investigation

Give the lead a way to choose a specialist and a separate rule saying which calls the operator permits. Add this block to `review.py`.

```python
async def main():
    instruction = "Review the release. If it fails, check whether customers are affected."
    route = await translate(Tape(path=PATH), instruction)
    scope = Route(first="release", then_on="blocked")

    for case in ("green", "red", "waiting"):
        review = await lead(instruction, route.choose, specialists(case), scope=scope)
        path = " -> ".join(f"{kind} {plan.status.verdict}" for kind, plan in review.reports)
        decision = staff(review.plans(), DUTIES, APPROVED, AVAILABLE)
        board = {bid.proposal.key: bid.proposal.target.engineer for bid in decision.accepted}
        print(case, path, review.state, board, sep=" | ")


if __name__ == "__main__":
    asyncio.run(main())
```

Run `uv run --isolated --locked python review.py`. The lead interprets the instruction once, then uses that rule with three different sets of evidence. The lead sees the children's verdicts. The application retains their proposed assignments.

There are two independent permission checks.

1. **May the lead consult this specialist?** `scope` represents the operator's approved instruction. `lead` compares the requested step with it before opening a child's reports. Try changing `then_on` to `"never"`. The red case stops with `out of scope` before reading customer evidence.
2. **May this assignment go on the board?** [`staff`](../research/harness/oncall.py) checks the duty, engineer, current evidence revisions and approval. It uses `admit` to choose among the eligible proposals, allowing one assignment per available engineer. `APPROVED` and `AVAILABLE` are sample inputs. In your application these come from the reviewer and the roster.

When the operator supplies a structured rule directly, use `scope.choose` in place of `route.choose` and omit the translation. When several independent agents share a resource, [collect their proposals before choosing winners](../research/harness/README.md#start-with-two-competing-proposals). Otherwise the first agent can take the only person qualified for a second job.

## Keep an agent running

So far you've supplied each change yourself. For an ambient agent, give the responsibility a row in a view. One duty row represents one open job. A workflow reads the reports for that job, publishes a plan and runs again when its dependencies change.

Suppose the release team and the incident team now open their own tickets. Both jobs can be active at the same time. Each specialist runs independently, so you can drop the lead and share just the staffing desk.

This excerpt from the [working Materialize application](../research/harness/installed.py) wires the same specialist into the SDK. The application registers `duties` and `reports` as views.

```python
@app.observable()
async def interpret(q: Question) -> Verdict:
    return await recorded(tape)(q)

@app.compute(reads=[reports], observes=[interpret])
async def investigate_duty(ctx: Ctx, key: str, kind: str) -> Finding:
    def read(index: int) -> Signal | None:
        return ctx.rows(reports).get(f"{key}/{index}")

    async def judge(question: Question) -> Verdict:
        return await ctx.observe(interpret, question)

    return await assess(RULES[kind], read, judge)

@app.workflow(over=duties, calls=[investigate_duty])
async def propose(ctx: Ctx, duty: Duty) -> Recommendation:
    finding = await ctx.compute(investigate_duty, duty.id, duty.kind)
    return recommend(duty, finding)
```

`ctx.rows` tracks which reports the investigation reads, including a missing report. `ctx.observe` records the answer to a model question. `ctx.compute` runs the read-only investigation. The workflow returns a plan that another workflow can read.

A separate workflow owns the staffing board. It reads the current plans, permissions and roster, calls `staff`, and uses `await ctx.maintain(publish, board)` while assignments exist. When the last approval disappears, the workflow stops declaring the board and the SDK calls its withdrawal handler.

**Try changing the evidence without changing its text.** With [DDIR built](../vendor/README.md) and a scratch Materialize instance on port 16875 or configured through `MZ_URL`, run the installed example. It creates and drops a disposable database and uses a simulated board.

```sh
uv run --isolated --locked python -m research.harness.installed
```

Watch the judgment count. The incident loses its assignment when revision 2 replaces revision 1. The count stays at four because the question and evidence text are identical. A reviewer must approve revision 2 before the assignment returns. This separation lets you reuse a model's interpretation while keeping authority current.

## Design your own agent

Start by writing the promise in one sentence. Then decide which parts of the harness you need.

| Question | Reach for | Example |
| --- | --- | --- |
| What does this input mean? | A judgment | Interpret a customer's notification request once. |
| What should I check next? | `investigate` | Read canary results only after compatibility passes. |
| What am I still responsible for? | A keyed workflow returning a `Plan` | Keep watching for a refund until the customer cancels or the notice is sent. |
| Which actions can coexist? | `admit` or `Ledger.issue` | Let one owner assign the shared on-call roster. |
| What did we do, and can we withdraw it? | `ctx.maintain` for a live target, a ledger for issued operations | Remove a stale assignment. Retain the receipt for a sent message. |

For a longer example, follow [a travel agent through cancellation and rebooking](../research/harness/travel.py). For a decision that needs no model, see [how two warehouses share a delivery promise](../research/harness/warehouse.py).
