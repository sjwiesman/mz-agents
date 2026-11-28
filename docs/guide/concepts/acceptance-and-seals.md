# Acceptance and seals

This page explains how the engine accepts a run, how steps, loop iterations and choices become fixed, and how a case ends. It is for workflow authors deciding what to put in a step and when a case should end.

## Why re-running needs a limit

Re-running on every change is what makes a workflow reactive. Unlimited, it is wrong. Once the reviewer has approved a $300 refund, a later change to the refund policy should not ask the reviewer again about a refund already paid. Once a ticket has ended, a change to its order row should not reopen it.

The engine stores one durable fact beside validity: an **acceptance**.

## Acceptance

A run is **accepted** after a second check, made strictly after the run was recorded, finds it still valid. The engine's **Settler** makes that check and writes one row. An acceptance is never undone.

What can be accepted:

| What | Accepted when | What it fixes |
|---|---|---|
| A run's **body** | the run is `done`, still valid, and its case **stands** | what the case owns. See [Ownership](ownership.md) |
| A **step**, **iteration** or **choice** | it ended in the run, every read made inside it is still current, and its case is **settled** | its result. The part is **sealed** |
| The body of a run that returned **`ctx.end(value)`** | as for any body | the case's result. The case **ends** |

A `pending` run is never accepted. Neither is a `failed` one, nor one whose reads have changed. **Stands** and **settled** are levels of certainty defined in [Ownership](ownership.md). For a root case both hold whenever its latest run is valid and did not fail.

The newest accepted run of a case is its **base**. Acceptance only ever moves the base forward.

## Steps

A **step** is a part of the body whose result is fixed once it returns. You write it as a function decorated with `@wf.step` and call it with `ctx.step`:

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    rules = ctx.rows(policy)["default"]
    remedy = await ctx.observe(decide, decide_prompt(ev.category, ev.tracking))
    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale="a reviewer declined the refund")
    return remedy

@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ev = await ctx.step(triage, ticket)
    remedy = await ctx.step(choose, ev)
    ...
```

A step runs inline, inside the case's own runs. It is not a separate process and not a separate case. Its reads and declarations are tagged with the step they were made in.

### Before the seal: live

While a step is not sealed, its reads count like any other. If the policy changes while `choose` waits on the reviewer, the run is rolled back and `choose` runs again with the new policy.

### At the seal: fixed

When a run reaches the end of the step and every read made inside it is still current, the Settler seals the step. The seal records which run's execution of the step counts, and that run's output for it.

### After the seal: read back

Every later run that reaches `await ctx.step(choose, ev)` reads the step's result from the seal and does not execute the step. The step's reads stop counting. A later policy change does not re-run the case on account of `choose`, and does not ask the reviewer again.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Live: a run enters the step
    Live --> Live: a read inside changes, the step runs again
    Live --> Sealed: the step returned and its reads are current
    Sealed --> [*]: later runs read the sealed result
```

### Facts about steps

- **A step's identity includes its arguments.** `ctx.step(choose, ev)` with a different `ev` is a different step, with its own seal. With `key=`, the step is named by the key instead, and reaching it with other arguments raises `StepInputChangedError`.
- **A step can be sealed while the body is not accepted.** A step is fixed by its own reads. The body around it may still be pending or rolled back. That is the "runs once" contract of a step.
- **Two runs may execute the same step.** If run 5 executes `choose` and run 6 also executes it before the seal lands, the seal names one of them. The other run is rolled back and re-runs once, reading the seal, even when the two outputs agree. You may see one extra run. You never see two results.
- **A step decides once.** Inside a step, `ctx.commit` is allowed and `ctx.maintain` raises `UsageError`. A committed effect declared in a step is a fact once sent.
- **A step is where a read stops counting.** Use a step for a decision that should not be re-made: a model's choice, a reviewer's answer, or a read of a field your own effect changes. See [Reacting to change](reacting-to-change.md).

## Loop iterations and choices

`ctx.each` and `ctx.loop` seal each iteration in turn, after the one before it. The loop keeps a **checkpoint**: the newest sealed iteration's index and the state it left. A run of the loop starts after the checkpoint, so a long loop does not re-execute its sealed iterations.

`ctx.first(*waits, name=)` waits for the first of several waits to resolve. Its **choice**, the winning index and value, is sealed. A later run reads the same winner, even if another of the waits resolves later.

## How a case ends

A body that returns a plain value has not ended its case. The value is the case's **current outcome**, which `client.outcome(wf, key)` reads, and the case stays live: its reads count, and it runs again when one changes. The Settler still accepts such a run, which fixes what the case owns and withdraws what the run dropped.

A case ends in one of three ways.

| How | What is maintained | What is committed | Children it declared |
|---|---|---|---|
| The body returns `ctx.end(value)` | what the ending run commits stays. A run that ends while it maintains an effect fails. Effects the ending run does not declare are undone as usual | stays | keep running, as the parent's sealed run declared them |
| Its row leaves the cases view, after `grace` | undone, newest confirmed first | stays if sent. Unsent commits are withdrawn | end the same way |
| `client.stop(wf, key)` | undone, newest confirmed first | stays if sent. Unsent commits are withdrawn | end the same way |

### Ending with `ctx.end`

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ...
    if remedy.kind == "refund":
        await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    return ctx.end(remedy)
```

When the Settler accepts a run that returned `ctx.end(value)`, the acceptance is the **case seal**, and the case has ended:

- the case's result is `value`, which `client.result(...)` and a parent's `await ctx.child(...)` return
- its reads stop counting, and nothing re-runs
- it owns exactly what its ending run declared, for good: commits only, since a run that ends while it maintains fails
- it exists whatever its source row does afterwards. Deleting the ticket row does not undo an ended ticket's refund.

A run that was in flight when the case ended is recorded and ignored.

There is no separate "accepted but not yet ended" state. One check and one row both accept the run and end the case. A consequence: a run that returned `ctx.end` and passed its check ends the case even if an input changes between the check and the write. While the seal is pending, `describe` shows the case as `sealing`.

`ctx.end` is a `UsageError` inside a step, an iteration, a check or an undo. Only the workflow body ends its case.

### Staying live

Some cases should stay reactive after they have an answer. The ticket above keeps its refund maintained for 120 days, so a chargeback on day 30 re-runs the body and the refund is reversed. A case that should stay live for as long as its row exists, such as a perk maintained while a customer is gold, never calls `ctx.end` at all: its current outcome tracks the data, and it ends when the row leaves.

To commit a maintained effect at a set time without ending the case, pass `commit_after=` or `commit_at=` to `ctx.maintain`. See [Time](time.md#commit-times).

### When the row leaves, or the case is stopped

A case of a view ends when its row leaves the view. With `Workflow(..., grace=timedelta(minutes=5))`, a row that leaves and comes back within five minutes resumes the same case, and nothing is undone. A row that comes back later starts a new case, `key~1`, with no memory of the last.

`client.stop(wf, key)` ends a case as if its row left: the case never runs again, and what it maintains and did not commit is undone. A case that already ended with `ctx.end` is not changed. For a case of a view, a new case starts once the row leaves and comes back.

## Next

Read [Ownership](ownership.md) for what an acceptance does to the effects a run omits.
