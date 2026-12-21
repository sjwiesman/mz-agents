# Build agents that respond to change

> “Drop me a line once the cash is back on my card.”

The customer wants one message, possibly days from now. The model can tell you what to watch for in one call. Your program has to remember the request, notice when the refund posts, and avoid sending the message twice.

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

## What makes up an agent?

Start with a **responsibility**, a promise your application keeps across updates. For order A17 the promise is “send one refund notice if the customer still wants it.” Each time something changes, your application asks what to do about that promise.

| Question | What you use | How long it lives |
| --- | --- | --- |
| What do we think should happen now? | A **plan** is a value containing the current status and zero or more proposed actions. | Return a fresh `Plan` on each evaluation. |
| Have we already acted? | A **ledger** is an in-memory record of each action issued and its outcome, including those still awaiting a reply. | Keep the same `Ledger` across updates. |
| Whose expertise do we need next? | A **lead** is a coordinator you write when one specialist's answer determines whether to consult another. | Call `lead(...)` for one review when you need delegation. |

`Plan` and `Ledger` are reusable types from [the harness](../research/harness/__init__.py). The [`lead` function](../research/harness/lead.py) belongs to the release example. You can write your own coordinator or leave it out. The notification agent uses a plan and a ledger. The release review uses a lead and plans.

### Watch a plan change while the ledger stays in place

Try this in `uv run --isolated --locked python` from the repository root. Start just after the refund posts. We already know the customer wants a refund notice, so we can leave the model out of this experiment.

```pycon
>>> from research.harness import Confirmed, Ledger
>>> from research.harness.alerts import Order, dispatch, plan
>>> order = Order("A17", 1, "refund", contact_allowed=True, events=frozenset({"refund"}))
>>> ledger = Ledger()
>>> draft = plan(order, ledger.history)
>>> draft
Plan(status='ready', proposals=(Proposal(key='A17/notice/1', target='refund'),))
>>> ledger.history.attempts
()

```

Lowercase `plan` is the Python function you write. Uppercase `Plan` is its return type. A **proposal** names one possible action. Its `key` identifies the operation (“the first notice for A17”) and its `target` says what to do (“send the refund notice”). Computing the plan leaves the ledger empty.

Now let `dispatch` check the draft against the current order and ask the ledger to issue it. **Issue** means assigning a number to an accepted proposal and recording it as pending. That numbered record is an **attempt**. Your application uses it to make the external call. Here we simulate the provider's reply.

```pycon
>>> batch = dispatch(ledger, order, draft)
>>> (attempt,) = batch.issued
>>> attempt.number, attempt.outcome
(1, None)
>>> plan(order, ledger.history)
Plan(status='awaiting receipt', proposals=())
>>> ledger.settle(attempt.number, Confirmed("message-42"))
>>> plan(order, ledger.history)
Plan(status='sent', proposals=())
>>> draft.status
'ready'

```

The order never changed. The ledger did. Each read of `ledger.history` gives the planner a fresh, read-only snapshot of the attempts. The original draft still says `ready`, which is why you check it again before acting.

## Build a notification agent

Start with the promise you want to make. **Send one notice for the customer's current request, provided they still want to hear from you.** The order system knows when money moves. The model only needs to understand the message.

Create `notify.py` in the repository root. Add the next four Python blocks in order, or open the [complete program](../research/harness/alerts.py).

### 1. Turn the message into a judgment

A **judgment** is an async function with one input and one answer. `Judgment[str, Watch]` means “give me text and await one of these five answers.” `Watch` is the application's name for the set of answers.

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

### 2. Write a function that returns a plan

`Order` holds the facts the application knows about one request. `watch` is the customer's intent. `events` contains things that have actually happened. The planner compares them and checks the history of earlier sends.

Read `Plan[str, Topic]` as “a status of type `str` and proposals whose targets are of type `Topic`.” You choose both types. `Plan("waiting for refund")` has no proposals. `Plan("ready", (notice,))` has one. The tuple lists candidates. It carries no instructions to execute them in sequence.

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
- **Look for prior work first.** `history.current(key)` finds a pending or confirmed attempt for the operation. If there is none, `history.check(notice)` can still tell you that the provider previously refused this particular proposal. This planner sends that case to review.

A waiting plan is a complete answer. Return it immediately. Your application calls `plan` again when the order or receipt changes.

### 3. Check permission at the point of action

The customer can opt out between the moment you prepare a draft and the moment you send it. **Admission** decides which proposed actions can go ahead together given current permission, prior attempts and available resources. A **guard** is a function that returns `None` to allow a proposal or a reason to block it.

`dispatch` is our application helper. It hands the ledger the proposals, a guard, and a function called `quote` that gives each eligible proposal a priority and any resources it needs. `Terms(1)` means priority 1 with no resources required, so we can supply an empty set of resource limits.

```python
def dispatch(ledger: Ledger[Topic, str], current: Order, draft: Plan[str, Topic]):
    def allowed(p: Proposal[Topic]) -> str | None:
        if p not in plan(current, ledger.history).proposals:
            return "no longer eligible"
        return None

    return ledger.issue(draft.proposals, guards=[allowed], quote=lambda p: Terms(1), limits={})
```

Pass the latest order as `current`. The guard recomputes the eligible notice and compares it with the draft. This catches a changed topic, a withdrawn event, a superseded request, or lost permission without asking the model again.

Use `admit(...)` when you just need a selection, as in the staffing example below. `ledger.issue(...)` also checks the ledger's history and records the winners. It returns a `Dispatch` with two collections.

- `batch.issued` contains the new attempts. Only these go to your provider. The ledger itself makes no network calls.
- `batch.blocked` contains `(proposal, reason)` pairs. A stale draft can be blocked before it ever becomes an attempt.

### 4. Follow the notice through settlement

**Settlement** attaches the provider's definitive reply to an attempt. Three identifiers play different roles here.

| Value | Who assigns it | What it identifies |
| --- | --- | --- |
| `"A17/notice/1"` | Your application | The operation to perform at most once, even if the planner runs repeatedly |
| `1` | The ledger | The particular attempt the provider is answering, unique inside this ledger |
| `"message-42"` | The provider | A receipt confirming that it accepted the message |

`Ledger[Topic, str]` records proposals with `Topic` targets and confirmations with `str` receipts. Create it once, outside the update loop. Creating an empty ledger on each update would lose the record of the first send.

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

If permission disappears **after** issue, keep the attempt open. A timeout leaves the outcome unknown. Here is how [the ledger](../research/harness/settlement.py) handles the next proposal.

| Provider reply | What to record | What can be issued again? |
| --- | --- | --- |
| No reply yet | Leave the attempt pending. | Nothing with the same key. |
| Accepted | `ledger.settle(number, Confirmed(receipt))` | Nothing with the same key. |
| Definitively declined | `ledger.settle(number, Refused(reason))` | The same proposal stays blocked. A different target for that key can be considered. |

Use one writer and share a ledger wherever operations share keys or draw on the same quota. Pending and confirmed attempts count against that quota. A refusal frees capacity. The ledger lives in memory for the life of this program. The example treats issue as the send boundary and simulates the reply immediately. If you introduce a queue, check permission again at the actual send. [The notification tests](../research/harness/test_alerts.py) cover changes on both sides of issue.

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

There are three roles in this program. Each **specialist** reads evidence about one job and returns a plan. The **lead** chooses which specialist to consult next and collects their plans. The **staffing desk** decides which people can take the proposed jobs. Each role is an ordinary Python function.

Run the [complete example](../research/harness/review.py).

```sh
uv run --isolated --locked python -m research.harness.review
```

```text
green | release ready | finished | {'release': 'Jo'}
red | release blocked -> incident ready | finished | {'checkout': 'Jo'}
waiting | release unclear | escalated | {}
```

Read the second line from left to right. In the `red` scenario the canary failed (`release blocked`). The incident specialist found that external customers could no longer place orders (`incident ready`). The lead has an answer to the operator's question (`finished`). The staffing desk picked Jo for checkout. The release still cannot ship.

### Stop as soon as you know enough

An **investigation** is a bounded loop for answering one question. Use it when one answer determines which evidence to read next. Write a function for one step. Return `Continue(state)` to take another step or `Stop(result)` to answer the caller. If the step budget runs out first, `investigate` returns `Exhausted` with the last state.

Here is the [specialist's implementation](../research/harness/oncall.py). `read(i)` looks up the report for check `i`. Each report has text and a revision number identifying the version we read. `judge` sees a `Question` containing one rule and the matching text. It returns a `Verdict` for that check. The specialist returns a `Finding` for the whole investigation, including the revisions it used.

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

The state is a tuple of evidence revisions. Its length tells the agent which check comes next. For example, `Finding("blocked", (1, 1))` means the specialist read revision 1 of both reports and the second check failed. Keeping the revisions lets an approver say “I reviewed exactly these reports.”

| Result | What the caller knows |
| --- | --- |
| `ready` | All checks passed. The specialist can propose work. |
| `blocked` | A check failed. The release agent can ask about customer impact. |
| `missing` | The next report hasn't arrived. A later update may resolve it. |
| `unclear` | A report arrived, but the specialist couldn't establish the answer. |
| `exhausted` | The investigation reached its step limit. The finding includes the revisions it saw. |

`limit` counts steps in this invocation. A delegated investigation has its own limit. Waiting overnight for a report belongs to the surrounding responsibility. Return `missing` and let the next update wake the workflow.

### Give each specialist a narrow tool

In this application a **duty** is a job to staff. `DUTIES` holds the jobs, each with an ID, a revision, a primary engineer and an optional backup. `Kind` tells us which specialist to ask (`"release"` or `"incident"`). The incident specialist handles the job with ID `"checkout"`.

A specialist returns a `Recommendation`. That's a local name for `Plan[Finding, Assignment]`. The same two fields from the notification agent now carry richer values.

| Field | Notification plan | Specialist plan |
| --- | --- | --- |
| `status` | A string such as `"ready"` | A `Finding` with the verdict and evidence revisions |
| `proposals` | A possible notice for one request | Possible assignments, each naming a duty, an engineer and the revisions that justify the choice |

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

`specialists("red")` returns the `inspect` function. Calling `await inspect("release")` uses `signals("red")` for the failing canary. Calling `await inspect("incident")` uses `signals("page")` for the customer impact reports. Replace those fixtures with reads from your monitoring system. Keep those reads inside `inspect` so the incident reports are only opened if the lead asks for them.

`recommend` converts the finding to a plan. A ready incident can go to Jo or Sam. Both proposals have the same operation key, `checkout`, so the staffing desk can select at most one. A blocked release produces a finding with no assignment proposals.

## Delegate a second investigation

The [lead](../research/harness/lead.py) is itself an investigation. A specialist's step reads one report. The lead's step chooses whether to ask a specialist, finish, or escalate. You supply two functions and a permission rule.

| Input to `lead` | What it does |
| --- | --- |
| `choose(brief)` | Takes a `Brief` containing the operator's instruction and the verdicts so far. Returns a `Choice` of `"release"`, `"incident"`, `"finish"` or `"escalate"`. |
| `inspect(kind)` | Calls the requested specialist and returns its plan. Only this function needs access to the underlying reports. |
| `scope` | States the operator's approved rule. The lead checks each choice against it before following it. |

A `Route` is a rule with two fields. `first` names the specialist to consult first. `then_on` gives the verdict that calls for the other specialist, or `"never"` to stop after one. An inconclusive finding triggers escalation. Here `translate` asks a model to infer a route from the instruction. The application supplies the approved route independently as `scope`.

Add this block to `review.py`.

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

Run `uv run --isolated --locked python review.py`. The program translates the instruction once, then uses that rule with three different sets of evidence.

### Follow one call to `lead`

In the `red` case the lead takes three steps. The chooser sees only the instruction and the verdicts in the first column.

| Verdicts so far | Choice | What the lead does |
| --- | --- | --- |
| None | `release` | Saves the release plan. Its finding is `blocked` and it proposes no assignments. |
| Release blocked | `incident` | Saves the checkout plan. Its finding is `ready` and it proposes Jo or Sam. |
| Release blocked, incident ready | `finish` | Returns both plans in a completed `Review`. |

The returned `Review` has a `state` describing how the lead stopped and `reports` containing the specialist names and plans. `review.plans()` gives the staffing desk those plans keyed by duty ID only when the review finished. If the lead escalates, repeats a specialist, exceeds its step limit or goes out of scope, you can still inspect `reports`, but `plans()` returns `{}`. Try passing `limit=2` to `lead`. In the red case both specialists have answered, yet the lead has no step left to finish.

### Choose who gets the job

There are two independent permission checks.

1. **May the lead consult this specialist?** Try changing `then_on` in `scope` to `"never"` with the default step limit. The red case stops with `out of scope` before reading customer evidence.
2. **May this assignment go on the board?** [`staff`](../research/harness/oncall.py) checks the duty, engineer, current evidence revisions and approval. `APPROVED` and `AVAILABLE` are sample inputs. In your application these come from the reviewer and the roster.

For each eligible assignment, `staff` pairs the proposal with its `Terms`. That pair is a **bid**. For checkout, Jo's bid has `Terms(100, (Claim("Jo"),))`. The value 100 sets the priority and the **claim** requests Jo's one available assignment slot. The backup, Sam, scores 99. Both bids have the key `checkout`, so at most one can win.

`admit` returns a `Decision` with accepted bids and blocked proposals with reasons. Here Jo is available and wins. The example prints that selection as a dictionary. It makes no external assignment and needs no ledger.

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

A separate workflow owns the staffing board. The board is a **maintained target**, a description of what should exist right now. The workflow reads the current plans, permissions and roster, calls `staff`, and uses `await ctx.maintain(publish, board)` while assignments exist. When the last approval disappears, the workflow stops declaring the board and the SDK calls its withdrawal handler. You can remove an assignment from a board. A message, once sent, needs a record of the send even after the original request disappears.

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
