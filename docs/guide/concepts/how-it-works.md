# How it works

This page gives you the whole model of mz-agents on one page. Read it first. The other concept pages take each idea in turn and add the detail.

## The example

A ticket arrives about an order. The workflow classifies the ticket, chooses a remedy, asks a person to approve a large refund, pays the refund through a payment provider and emails the customer.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    pay = ctx.get(payments, ticket.order_id, fields=("open_chargeback",))
    if pay.open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ev = await ctx.step(triage, ticket)          # asks a model and the carrier, through tools
    remedy = await ctx.step(choose, ev)          # asks a model, and a person for large refunds
    if remedy.kind == "refund":
        await ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
    return remedy
```

This is an ordinary async Python function. It has no event handlers, no "on change" callbacks and no explicit state machine. Yet if a chargeback appears while the reviewer is deciding, the approval request leaves the reviewer's queue and the ticket ends with `reply_only`. If the chargeback appears after the refund was paid, the refund is reversed. The rest of this page explains why.

## The model in six ideas

### 1. A run executes the body from the top

A **case** is one instance of a workflow, here one ticket. A **run** is one execution of the body for that case. Every run starts at the first line and reads its inputs from one consistent **snapshot** of the data, taken at one instant. A run never resumes from the middle. See [Runs and reads](runs-and-reads.md).

### 2. Everything the body waits for is a read

The body obtains everything from outside through `ctx`: a row of a table, a model's answer, a tool's result, a reviewer's approval, a timer, the outcome of its own payment, a child case's result. Each of these is a **read** of a named **key**. A key that has no value yet reads as absent.

When the body awaits an absent key, the run stops there and is recorded as `pending`. It does not sleep in memory. When the answer arrives, the key's value changes, and the engine runs the body again from the top. This time the answer is in the snapshot, so the body gets past that line and goes on to the next wait.

Answers already recorded are read back by key. A re-run does not call the model again, does not call the tool again and does not ask the reviewer again.

### 3. The engine records what each run read, and re-runs when a read changes

The engine records every key a run read, with the value it saw, and everything the run **declared**: the effects it wants made, the child cases it wants to exist, and the questions it wants answered. A run stays **valid** while every value it read still matches the current value. When one stops matching, the case runs again. This check never stops while the case is unfinished. See [Reacting to change](reacting-to-change.md).

That is why the example reacts to a chargeback. The body read `open_chargeback`. When the flag changes, the run that read it is no longer valid, and the next run sees the chargeback and returns `reply_only`.

### 4. Acceptance fixes what should stop changing

Re-running forever is not what you want. A remedy a model chose should not be chosen again because the refund it chose changed the order's refunded total. So the engine **accepts** a run, or a part of a run, after a second check finds it still valid. An accepted step is **sealed**: its result is fixed, and later runs read that result instead of running the step. An accepted run that returned and asked to end its case **finishes** the case. Nothing re-runs after that. See [Acceptance and seals](acceptance-and-seals.md).

### 5. What a case declares is what it owns

A run declares effects. A later run may stop declaring one. Whether that omission means "withdraw it" depends on the run. Only an accepted run withdraws what it omits. A run that is pending, failed or no longer valid **holds** what earlier runs declared: nothing new is admitted for it, and nothing confirmed for it is undone. A confirmed effect that no case owns any more is an **orphan**, and the engine undoes it with the undo its action declared. See [Ownership](ownership.md) and [Undo](undo.md).

### 6. External writes go through a gate

An **effect** is a write to a system the engine does not control, such as a refund. It cannot be rolled back, so it goes through a **gate**. The gate sends each effect once per **business key** (for a refund, the order), retries refusals within limits, re-sends an uncertain request only while the target can still deduplicate it, and stops at `unknown` when it cannot tell what happened. A person then decides. See [Effects](effects.md).

## One ticket, from start to end

```mermaid
sequenceDiagram
    autonumber
    participant D as Data and answers
    participant E as Engine
    participant B as Body (your code)
    D->>E: ticket row appears
    E->>B: run 1 against a snapshot
    B-->>E: pending on the classify tool
    D->>E: classify tool's answer recorded
    E->>B: run 2, answer now in the snapshot
    B-->>E: pending on the reviewer
    D->>E: reviewer approves
    E->>B: run 3
    B-->>E: declares the refund, pending on its outcome
    E->>D: gate sends the refund once
    D->>E: refund confirmed
    E->>B: run 4
    B-->>E: done, returns the remedy
    E->>E: accepts run 4, the case is finished
```

Each arrow back from the body is a recorded run. Each arrow into the engine from the data side is a key changing value, which is what triggers the next run.

## What happens when the world changes

- **A chargeback appears while the reviewer is deciding.** The run that waits on the reviewer read `open_chargeback = false`. It stops being valid. The case no longer **stands** (see [Ownership](ownership.md)), so its approval request leaves the reviewer's queue at once. The next run returns `reply_only` and never declares a refund.
- **A chargeback appears after the refund was paid.** The next run returns `reply_only` and omits the refund. Once that run is accepted, the refund is owned by no case. It is an orphan, and the engine sends the reversal that the `refund` action declared as its `undo=`.
- **The flag flips and flips back within a few seconds.** The refund's action has a **settle window**: an effect must stay declared for that long before the gate sends it. A brief flap never reaches the payment provider. See [Reacting to change](reacting-to-change.md).
- **The runtime crashes.** Nothing is lost. A run in flight recorded nothing and runs again. A refund whose request may have been sent is sent again with the same idempotency key, or marked `unknown` if that is not safe. See [Effects](effects.md).

## Contrast with replay-based engines

Engines such as Temporal and Azure Durable Functions make code durable by **replay**. They record a history of commands and results, and after a failure they run the code again and match each command to the next event in the history. The code must issue the same commands in the same order every time. That rule is why those engines need a patching or versioning API to change code under running workflows, and why reacting to new data after a step finished takes a separate mechanism such as signals.

mz-agents compares **what a run declared** with what exists, and never matches commands against a history. So:

| | Replay engine | mz-agents |
|---|---|---|
| After a failure | replays the history | runs the body again from the top against current data |
| Order of commands | must match the history | free. Branch on anything you read |
| Changing code under running cases | patching API or pinned versions | the next run uses the new code |
| Reacting to changed data | signals or updates you wire up | the default: a changed read re-runs the body |
| A finished step | a recorded event | a sealed step, read back by key |

In exchange, your body must be a **function of what it reads**. Use `ctx.now` instead of the wall clock, do all I/O through `ctx`, and use no randomness. Each awaited answer costs one more run, so mz-agents suits processes that run for minutes to days, such as back-office work that waits on people and data. It is a poor fit for a chat agent with many fast tool turns or for a tight loop, because every wait is a full re-run of the body.

## Next

Read [Runs and reads](runs-and-reads.md) for what a run is and what it records.
