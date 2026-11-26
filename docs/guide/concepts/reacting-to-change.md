# Reacting to change

This page explains when the engine runs a case again, what a re-run repeats and what it does not, and how the settle window keeps flapping data from reaching your payment provider. It is for workflow authors who want to predict how their body behaves as data changes.

## Validation never stops

A database using optimistic concurrency control checks a transaction's reads once, at commit. mz-agents checks a run's reads for as long as the case is live.

A run is **valid** while every value it read still matches the current value of its key. When one stops matching, the run is **rolled back** and the case is **due**: the engine runs the body again from the top against a fresh snapshot. The new run reads the new value and declares afresh.

Only reads that still count are checked. These are the **live reads**: the reads of the case's latest run, outside every sealed step, iteration or choice. A case that ended has no live reads. See [Acceptance and seals](acceptance-and-seals.md).

## What triggers a re-run

Any change to a key that a live read names. In practice:

| Change | Example |
|---|---|
| A row field you read changes | a chargeback sets `payments.open_chargeback` to true |
| An awaited answer arrives | an observation is answered, such as the one that asks the model, or the reviewer approves |
| A timer fires | the approval's four-hour timeout passes |
| Your effect reaches a final state | the refund is `confirmed`, `failed` or undone |
| A child case ends or fails | the fraud review ends with a verdict |
| An event is sent | `client.send(wf, case_id, "customer_reply", payload)` |
| A failed run's input appears | the missing order row arrives |

Waiting is the same mechanism as reacting. A run that awaits an observation records a read of the answer's key as absent. When the answer is written, that read stops matching, and the body runs again with the answer in its snapshot.

## What does not trigger a re-run

- **A field you did not read.** Each field of a row is its own key. `ctx.get(payments, order_id, fields=("open_chargeback",))` reads one field, so a change to `refunded_cents` does not re-run the body. Without `fields=`, every field of the row model is read.
- **A read inside a sealed step.** Once `triage` is sealed, its reads stop counting. A later change to the order's tracking number does not re-run the case, and does not re-classify the ticket.
- **A recorded observation**, such as a model's answer, unless you passed `expire_after=` and the new answer differs. The same observation, version and arguments are the same key.
- **Anything, once the case has ended.**

## What a re-run repeats and what it does not

A re-run executes your body code again from the first line. That is cheap compared to what it does not repeat:

| On a re-run | Repeated? |
|---|---|
| Your Python code | Yes, from the top |
| An observation with the same arguments, such as a model's prompt | No, unless `expire_after=` expired. The answer is read back by key |
| An approval with the same material fields | No. The reviewer's answer is read back |
| A sealed step | No. Its result is read from its seal |
| An effect with the same arguments | No. Same arguments, same effect, sent at most once |
| A child case with the same key | No. Same key, same child |

So a re-run that reaches `await ctx.maintain(refund, Refund(order_id="o-3", amount_cents=4000))` again does not refund again. It is the same effect, and the await returns its recorded outcome. The same holds for `ctx.commit`.

What a re-run **can** change is what it declares. If the new run takes a different branch, it declares different effects and children, and it may omit ones an earlier run declared. Whether an omission withdraws or holds is the subject of [Ownership](ownership.md). An accepted omission undoes a maintained effect and leaves a sent committed effect in place.

## A worked example: a chargeback during review

```mermaid
sequenceDiagram
    participant P as payments row
    participant E as Engine
    participant R as Reviewer queue
    Note over E: run 3 is pending on the approval<br/>it read open_chargeback = false
    E->>R: request shown
    P->>E: open_chargeback = true
    Note over E: run 3 rolled back, the case no longer stands
    E->>R: request withdrawn from the queue
    E->>E: run 4 reads true, returns reply_only (no ctx.end yet)
    P->>E: open_chargeback = false
    Note over E: run 4 rolled back
    E->>E: run 5 reaches the same approval
    E->>R: same request shown again, with its original deadline
```

When the flag clears, run 5 asks for the same approval with the same material fields, so it is the same request. If the reviewer had already answered, run 5 reads that answer and goes on.

## The settle window

Inputs arrive at different times. A decision made at one instant may be about to change because of an input still on its way. If the gate sent every effect the moment a run declared it, a flapping input would send refunds a moment later reversed.

Each action has a **settle window**, set with `settle=` on `@action`:

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), undo=reverse)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    ...
```

The gate sends an effect only after the case's runs have declared it, without a break, for the whole window. A re-run that declares the same effect keeps the window running. A run that omits it means the effect is no longer wanted by that run, so it cannot be admitted. If a later run declares it again, the window starts over.

### Flaps

A **flap** is data that changes and changes back. With a settle window:

- **A flap inside the window costs nothing outside.** The chargeback flag turns true for five seconds and back. The run in between omits the refund. The refund had not been sent, so the omission costs nothing. When the flag clears, the refund is declared again and waits a fresh window. The payment provider sees one refund, or none.
- **A flap after a maintained effect is sent costs a compensation.** If the flag turns true after the refund was sent, and a run that omits the refund is accepted, the refund is undone. See [Undo](undo.md). If the flag clears after the reversal confirmed, the next run maintains the refund under its next issue, and the refund is sent again, after its settle window. If the flag clears before the reversal is sent, the case owns the refund again and the reversal is not sent. If it clears while the reversal is in flight, the reversal completes and then the refund is sent once more. Each flap costs at most one reversal and one new request. If a reversed refund must stay reversed, `commit` it rather than maintain it, or end the case. See [An undone effect declared again](effects.md#an-undone-effect-declared-again).
- **A flap after a committed effect is sent costs nothing more.** It is a fact. A run that omits it, or declares it with other args, changes nothing at the target.

The settle window is a heuristic, not a guarantee. It reduces admissions of decisions that are about to change, and does not prevent them. Choose it by how long your inputs take to settle, and maintain the effects you can reverse.

## Patterns that follow from re-running

### Read what your own effect changes inside a step

The refund raises `payments.refunded_cents`. If your body reads `refunded_cents` outside a step to decide how much to refund, the refund changes the field, the run is rolled back, and the next run decides differently, perhaps not to refund at all, which undoes the refund. Read such fields inside a step: once the step is sealed, its reads stop counting.

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    paid = ctx.get(payments, ev.order_id, fields=("refunded_cents",))
    ...
```

Declare `changes=[Changes(payments, "order_id", "refunded_cents")]` on the action. A run that reads the field outside a step or iteration and declares an effect that changes it for the same row then fails with `UsageError`.

### Return rather than wait when you change your mind

A run that returns can be accepted and withdraw what it dropped. A run that waits holds everything. If the chargeback means "no refund", return `reply_only` at once rather than awaiting something first. See [Ownership](ownership.md).

### Decide before you maintain

An effect maintained before `await ctx.approval(...)` stays declared while the person decides, and the gate may send it. Decide first, and maintain only after the approval.

### A case that never ends reads forever

A case whose body never returns `ctx.end`, and whose row never leaves, stays live: every change to what it reads runs it again, for as long as the row is there. That suits an entitlement maintained over all subscriptions, and it has a cost. Keep its reads narrow. A budget on the observations it makes is a good idea, so a churning input cannot run up model costs without bound.

### Confine widely read keys

A single-row policy table read by every ticket re-runs every open ticket when it changes. Read it inside a step, so that only tickets whose step is not yet sealed re-run.

## Next

Read [Acceptance and seals](acceptance-and-seals.md) for how re-running stops.
