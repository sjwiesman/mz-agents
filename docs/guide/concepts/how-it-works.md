# How it works

This page gives you the whole model of mz-workflows on one page. Read it first. The other concept pages take each idea in turn and add the detail.

## Why

An agent that acts on business data takes actions that outlive the data behind them. A hold placed for a recall must be released when the recall is lifted, and a refund must be reversed when a chargeback opens. A materialized agent lets you declare which actions should be in effect given the current data, and the engine keeps them so: it runs the decision again when something it read changes, and brings the agent's actions in line with the new decision. A materialized view keeps a query's results current as its inputs change. A materialized agent does the same for the actions a decision calls for. [Compared with durable workflows](compared.md) sets this against the process-shaped model of Temporal, Restate and DBOS.

In code, a materialized agent is a `Workflow`, and each instance of it is a **case**.

## The model

A materialized agent runs one **case** for each row of a view, for as long as the row is there. The body is a plain function of the data: the engine runs it again from the top whenever something it read changes, and whatever it returns is the case's current outcome. The body asks for actions in two ways. **maintain** means *this should be so for as long as I say it*: when a later run stops saying it, the engine undoes it, and when a run says it again, the engine does it again. **commit** means *do this one time*: once sent, it is a fact. A case ends in one of two ways. If the row leaves the view, what was maintained is undone. If the body says **end**, what was maintained is committed. Either way, what was committed stays. If the row comes back later, after any `grace=` the workflow allows, that is a new case, starting fresh.

For each action, the choice between maintain and commit comes down to one question: *if the reason for this goes away, should it be taken back?*

## The example

A ticket arrives about an order. The workflow classifies the ticket, chooses a remedy, asks a person to approve a large refund, pays the refund through a payment provider, and keeps the refund reversible while a chargeback could still arrive. Its cases come from a view that keeps every ticket for that window, open or closed: `Workflow("order_exception", cases=tickets_in_window)`.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    pay = ctx.rows(payments, fields=("open_chargeback",))[ticket.order_id]
    if pay.open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    ev = await ctx.step(triage, ticket)          # asks a model and the carrier, through observables
    remedy = await ctx.step(choose, ev)          # asks a model, and a person for large refunds
    if remedy.kind == "refund":
        await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    return ctx.end(remedy)
```

This is an ordinary async Python function. It has no event handlers, no "on change" callbacks and no explicit state machine. Yet if a chargeback appears while the reviewer is deciding, the approval request leaves the reviewer's queue and the ticket ends with `reply_only`. If the chargeback appears after the refund was paid, the refund is reversed. After 120 days the case ends, and the refund is permanent. The rest of this page explains why.

## The model in seven ideas

### 1. A run executes the body from the top

A **case** is one instance of a workflow, here one ticket. A **run** is one execution of the body for that case. Every run starts at the first line and reads its inputs from one consistent **snapshot** of the data, taken at one instant. A run never resumes from the middle. See [Runs and reads](runs-and-reads.md).

### 2. Everything the body waits for is a read

The body obtains everything from outside through `ctx`: a row of a table, a model's answer, an observable's result, a reviewer's approval, a timer, the outcome of its own payment, a child case's result. Each of these is a **read** of a named **key**. A key that has no value yet reads as absent.

When the body awaits an absent key, the run stops there and is recorded as `pending`. It does not sleep in memory. When the answer arrives, the key's value changes, and the engine runs the body again from the top. This time the answer is in the snapshot, so the body gets past that line and goes on to the next wait.

Answers already recorded are read back by key. A re-run does not call the model again, does not call the observable again and does not ask the reviewer again.

### 3. The engine records what each run read, and re-runs when a read changes

The engine records every key a run read, with the value it saw, and everything the run **declared**: the effects it maintains or commits, the child cases it wants to exist, and the questions it wants answered. A run stays **valid** while every value it read still matches the current value. When one stops matching, the case runs again. This check never stops while the case is live. See [Reacting to change](reacting-to-change.md).

That is why the example reacts to a chargeback. The body read `open_chargeback`. When the flag changes, the run that read it is no longer valid, and the next run sees the chargeback and ends with `reply_only`.

### 4. Returning is an outcome, `ctx.end` is an ending

A body that returns a plain value has not ended its case. The value is the case's **current outcome**, and the body runs again when something it read changes. A body that returns `ctx.end(value)` asks to end the case with `value` as its result. A case also ends when its row leaves the view, or when `client.stop` stops it. See [Acceptance and seals](acceptance-and-seals.md#how-a-case-ends).

### 5. Acceptance fixes what should stop changing

A remedy a model chose should not be chosen again because the refund it chose changed the order's refunded total. So the engine **accepts** a run, or a part of a run, after a second check finds it still valid. An accepted step is **sealed**: its result is fixed, and later runs read that result instead of running the step. An accepted run that returned `ctx.end` ends the case. Nothing re-runs after that. See [Acceptance and seals](acceptance-and-seals.md).

### 6. Maintain or commit: what an omission means

A run declares effects. A later run may stop declaring one. Only an accepted run withdraws what it omits: a run that is pending, failed or no longer valid **holds** what earlier runs declared. What an accepted omission does depends on how the effect was declared:

- A **maintained** effect is undone, through the `undo=` its action declares. If a later run maintains it again, the engine does it again.
- A **committed** effect is withdrawn if it was not sent yet. Once sent, it is a fact, and no run undoes it.

When the case ends with `ctx.end`, what the ending run committed stays: a run that ends while it maintains fails. When the case ends because its row left, every maintained effect not yet committed is undone. See [Ownership](ownership.md), [Undo](undo.md) and [Choosing maintain or commit](../programming/maintain-or-commit.md).

### 7. External writes go through a gate

An **effect** is a write to a system the engine does not control, such as a refund. It cannot be rolled back, so it goes through a **gate**. The gate sends each effect once per **business key** (for a refund, the order), retries refusals within limits, re-sends an uncertain request only while the target can still deduplicate it, and stops at `unknown` when it cannot tell what happened. A person then reconciles it. See [Effects](effects.md).

## One ticket, from start to end

```mermaid
sequenceDiagram
    autonumber
    participant D as Data and answers
    participant E as Engine
    participant B as Body (your code)
    D->>E: ticket row appears
    E->>B: run 1 against a snapshot
    B-->>E: pending on the classify observable
    D->>E: classify observable's answer recorded
    E->>B: run 2, answer now in the snapshot
    B-->>E: pending on the reviewer
    D->>E: reviewer approves
    E->>B: run 3
    B-->>E: declares the refund, pending on its outcome
    E->>D: gate sends the refund once
    D->>E: refund confirmed
    E->>B: run 4
    B-->>E: pending on the 120-day timer
    D->>E: the timer fires
    E->>B: run 5
    B-->>E: done, returns ctx.end(remedy)
    E->>E: accepts run 5, the case ends and the refund is committed
```

Each arrow back from the body is a recorded run. Each arrow into the engine from the data side is a key changing value, which is what triggers the next run.

## What happens when the world changes

- **A chargeback appears while the reviewer is deciding.** The run that waits on the reviewer read `open_chargeback = false`. It stops being valid. The case no longer **stands** (see [Ownership](ownership.md)), so its approval request leaves the reviewer's queue at once. The next run ends the case with `reply_only` and never declares a refund.
- **A chargeback appears after the refund was paid.** The next run returns `ctx.end(reply_only)` and does not maintain the refund. Once that run is accepted, the case ends, and the refund it maintained and the ending run omits is undone: the engine sends the reversal that the `refund` action declared as its `undo=`.
- **The ticket is closed.** Nothing happens: the cases view keeps the ticket for the window. A row that leaves the cases view before the body ends the case ends it, and the refund it maintains is undone. That is why the view keeps the ticket until after the 120 day timer fires. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **The flag flips and flips back within a few seconds.** The refund's action has a **settle window**: an effect must stay declared for that long before the gate sends it. A brief flap never reaches the payment provider. See [Reacting to change](reacting-to-change.md).
- **The runtime crashes.** Nothing is lost. A run in flight recorded nothing and runs again. A refund whose request may have been sent is sent again with the same idempotency key, or marked `unknown` if that is not safe. See [Effects](effects.md).

## Contrast with replay-based engines

Engines such as Temporal and Azure Durable Functions make code durable by **replay**. They record a history of commands and results, and after a failure they run the code again and match each command to the next event in the history. The code must issue the same commands in the same order every time. That rule is why those engines need a patching or versioning API to change code under running workflows, and why reacting to new data after a step finished takes a separate mechanism such as signals.

mz-workflows compares **what a run declared** with what exists, and never matches commands against a history. So:

| | Replay engine | mz-workflows |
|---|---|---|
| After a failure | replays the history | runs the body again from the top against current data |
| Order of commands | must match the history | free. Branch on anything you read |
| Changing code under running cases | patching API or pinned versions | the next run uses the new code |
| Reacting to changed data | signals or updates you wire up | the default: a changed read re-runs the body |
| A finished step | a recorded event | a sealed step, read back by key |
| Taking back a decision | a compensation branch you write | the run stops maintaining the effect, and the engine undoes it |

In exchange, your body must be a **function of what it reads**. Use `ctx.now` instead of the wall clock, do all I/O through `ctx`, and use no randomness. Each awaited answer costs one more run, so mz-workflows suits processes that run for minutes to days, such as back-office work that waits on people and data. It is a poor fit for a chat agent with many fast observable turns or for a tight loop, because every wait is a full re-run of the body.

## Next

Read [Runs and reads](runs-and-reads.md) for what a run is and what it records.
