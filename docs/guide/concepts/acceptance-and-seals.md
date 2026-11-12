# Acceptance and seals

This page explains why a case does not re-run forever: how the engine accepts a run, how steps, loop iterations and choices become fixed, and how a case finishes. It is for workflow authors deciding what to put in a step and when a case should end.

## Why re-running needs a limit

Re-running on every change is what makes a workflow reactive. Unlimited, it is wrong. Once the reviewer has approved a $300 refund, a later change to the refund policy should not ask the reviewer again about a refund already paid. Once a ticket is closed, a change to its order row should not reopen it.

The engine stores one commitment beside validity: an **acceptance**.

## Acceptance

A run is **accepted** after a second check, made strictly after the run was recorded, finds it still valid. The engine's **Settler** makes that check and writes one row. An acceptance is never undone.

What can be accepted:

| What | Accepted when | What it fixes |
|---|---|---|
| A run's **body** | the run is `done`, still valid, and its case **stands** | what the case owns. See [Ownership](ownership.md) |
| A **step**, **iteration** or **choice** | it ended in the run, every read made inside it is still current, and its case is **settled** | its result. The part is **sealed** |
| The body of a run that **asked to end** the case | as for any body | the case's result. The case is **finished** |

A `pending` run is never accepted. Neither is a `failed` one, nor one whose reads have changed. **Stands** and **settled** are levels of commitment defined in [Ownership](ownership.md). For a root case both hold whenever its latest run is valid and did not fail.

The newest accepted run of a case is its **base**. Acceptance only ever moves the base forward.

## Steps

A **step** is a part of the body whose result is fixed once it returns. You write it as a function decorated with `@wf.step` and call it with `ctx.step`:

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    rules = ctx.get(policy)
    remedy = await ctx.model(decide_prompt(ev.category, ev.tracking), output=Remedy)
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
- **A step is where a read stops counting.** Use a step for a decision that should not be re-made: a model's choice, a reviewer's answer, or a read of a field your own effect changes. See [Reacting to change](reacting-to-change.md).

## Loop iterations and choices

`ctx.each` and `ctx.loop` seal each iteration in turn, after the one before it. The loop keeps a **checkpoint**: the newest sealed iteration's index and the state it left. A run of the loop starts after the checkpoint, so a long loop does not re-execute its sealed iterations.

`ctx.first(*waits, name=)` waits for the first of several waits to resolve. Its **choice**, the winning index and value, is sealed. A later run reads the same winner, even if another of the waits resolves later.

## Finishing a case

A run that returns normally asks to end its case. When the Settler accepts that run, the acceptance is the **case seal** and the case is **finished**:

- the case's result is the sealed run's output, which `client.result(...)` and a parent's `await ctx.child(...)` return
- its reads stop counting, and nothing re-runs
- it owns exactly what its sealed run declared, for good
- it exists whatever its source row does afterwards. Deleting the ticket row does not undo a finished ticket's refund.

A run that was in flight when the case finished is recorded and ignored.

There is no separate "accepted but not yet finished" state. One check and one row both accept the run and finish the case. A consequence: a run that asked to end and passed its check finishes the case even if an input changes between the check and the write.

### Staying open: `ctx.keep_open`

Some cases should stay reactive after they have an answer. The ticket's refund should be reversed if a chargeback arrives within 120 days.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.keep_open(timedelta(days=120))
    ...
    return remedy
```

With `keep_open`, a run that returns is `done` but does not ask to end the case. The Settler still accepts it, which fixes what the case owns and withdraws what the run dropped. The case is not finished, so its reads stay live. A chargeback on day 30 re-runs the body. When the 120-day timer fires, the body runs once more, and that run's return ends the case.

The 120 days count from the first run that called `keep_open`. Re-runs do not push the deadline back. See [Time](time.md).

## Ending a case early

`client.cancel(wf, case_id)` removes a case for good, finished or not. It stops owning what it declared, and every committed effect that only it owned becomes an orphan and is undone. See [Undo](undo.md).

## Next

Read [Ownership](ownership.md) for what an acceptance does to the effects a run omits.
